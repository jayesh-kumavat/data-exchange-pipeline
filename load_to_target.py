"""Load cleaned data into PostgreSQL (or SQLite if pg isn't available)."""
from dotenv import load_dotenv
import io
import sqlite3
import pandas as pd
import os
import logging

load_dotenv()

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(os.path.join(os.path.dirname(__file__), "logs", "pipeline.log")),
        logging.StreamHandler(),
    ],
)

BASE_DIR = os.path.dirname(__file__)
CLEANED_FILE = os.path.join(BASE_DIR, "data", "target", "orders_cleaned.csv")
DB_PATH = os.path.join(BASE_DIR, "data", "target", "pipeline.db")
CHUNK_SIZE = 50_000

DB_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": os.getenv("PG_PORT", "5432"),
    "dbname": os.getenv("PG_DB", "pipeline_db"),
    "user": os.getenv("PG_USER"),
    "password": os.getenv("PG_PASSWORD"),
}

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS orders (
    order_id INTEGER PRIMARY KEY,
    customer_name TEXT NOT NULL,
    product TEXT NOT NULL,
    quantity INTEGER,
    price REAL,
    order_date TEXT NOT NULL,
    status TEXT DEFAULT 'unknown',
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)"""

COLUMNS = ["order_id", "customer_name", "product", "quantity", "price", "order_date", "status"]


def load_postgres():
    import psycopg2
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    cur.execute(CREATE_TABLE)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_orders_date ON orders(order_date)")
    cur.execute("TRUNCATE TABLE orders")
    conn.commit()

    total = 0
    for chunk in pd.read_csv(CLEANED_FILE, chunksize=CHUNK_SIZE):
        buf = io.StringIO()
        chunk[COLUMNS].to_csv(buf, index=False, header=False, sep="\t", na_rep="\\N")
        buf.seek(0)
        cur.copy_from(buf, "orders", sep="\t", null="\\N", columns=COLUMNS)
        conn.commit()
        total += len(chunk)
        logger.info(f"  loaded {len(chunk)} rows (total: {total})")

    cur.close()
    conn.close()
    logger.info(f"PostgreSQL load done: {total} rows")
    return True


def load_sqlite():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(CREATE_TABLE)
    conn.execute("DELETE FROM orders")
    conn.commit()

    total = 0
    for chunk in pd.read_csv(CLEANED_FILE, chunksize=CHUNK_SIZE):
        chunk[COLUMNS].to_sql("orders", conn, if_exists="append", index=False)
        total += len(chunk)
        logger.info(f"  batch: {len(chunk)} rows (total: {total})")

    conn.commit()
    conn.close()
    logger.info(f"SQLite load done: {total} rows")
    return True


def ensure_database_exists():
    import psycopg2
    from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT

    conn = psycopg2.connect(
        host=DB_CONFIG["host"],
        port=DB_CONFIG["port"],
        dbname="postgres",
        user=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
    )
    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    cur = conn.cursor()
    cur.execute(f"SELECT 1 FROM pg_database WHERE datname = '{DB_CONFIG['dbname']}'")
    if not cur.fetchone():
        cur.execute(f"CREATE DATABASE {DB_CONFIG['dbname']}")
        logger.info(f"Created database: {DB_CONFIG['dbname']}")
    cur.close()
    conn.close()


def load():
    if not os.path.exists(CLEANED_FILE):
        logger.error("No cleaned file found")
        return False

    try:
        import psycopg2
        ensure_database_exists()
        psycopg2.connect(**DB_CONFIG)
        logger.info("Connected to PostgreSQL, using COPY")
        return load_postgres()
    except Exception:
        logger.info("Postgres not available, falling back to SQLite")
        return load_sqlite()


if __name__ == "__main__":
    load()
