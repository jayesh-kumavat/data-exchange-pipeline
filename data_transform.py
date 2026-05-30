"""Transform staged CSV - dedup, normalize dates, partition by month."""
import logging
import os
import glob
from datetime import datetime
import pandas as pd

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
STAGING_DIR = os.path.join(BASE_DIR, "data", "staging")
TARGET_DIR = os.path.join(BASE_DIR, "data", "target")
PARTITION_DIR = os.path.join(TARGET_DIR, "partitioned")

CHUNK_SIZE = 100_000  # rows per chunk


def normalize_date(val):
    """Try a few common date formats, return None if nothing works."""
    if pd.isna(val):
        return None
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%m-%d-%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(str(val).strip(), fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def transform_chunk(df):
    df = df.drop_duplicates(subset=["order_id"], keep="first")
    df["order_date"] = df["order_date"].apply(normalize_date)
    df = df.dropna(subset=["customer_name", "product", "order_date"])
    df = df[df["quantity"] > 0]
    df["status"] = df["status"].fillna("unknown")
    return df


def transform():
    os.makedirs(TARGET_DIR, exist_ok=True)
    os.makedirs(PARTITION_DIR, exist_ok=True)

    staged_files = sorted(glob.glob(os.path.join(STAGING_DIR, "*orders.csv")))
    if not staged_files:
        logger.warning("No staged files found.")
        return None

    latest = staged_files[-1]
    logger.info(f"Transforming: {os.path.basename(latest)}")

    seen_ids = set()
    total_in = 0
    total_out = 0
    header_written = False

    output_path = os.path.join(TARGET_DIR, "orders_cleaned.csv")

    for chunk in pd.read_csv(latest, chunksize=CHUNK_SIZE):
        total_in += len(chunk)
        cleaned = transform_chunk(chunk)

        # dedup across chunks too
        cleaned = cleaned[~cleaned["order_id"].isin(seen_ids)]
        seen_ids.update(cleaned["order_id"].tolist())
        total_out += len(cleaned)

        if not header_written:
            cleaned.to_csv(output_path, index=False, mode="w")
            header_written = True
        else:
            cleaned.to_csv(output_path, index=False, mode="a", header=False)

        # partition by month
        cleaned["partition_month"] = cleaned["order_date"].str[:7]
        for month, group in cleaned.groupby("partition_month"):
            part_file = os.path.join(PARTITION_DIR, f"{month}.csv")
            group.drop(columns=["partition_month"]).to_csv(
                part_file, index=False, mode="a",
                header=not os.path.exists(part_file)
            )

        logger.info(f"  chunk: {len(chunk)} in -> {len(cleaned)} out")

    logger.info(f"Transform done. {total_in} -> {total_out} rows.")
    return output_path


if __name__ == "__main__":
    transform()
