"""Copies raw files into staging directory with timestamp prefix."""
import shutil
import os
from datetime import datetime
import logging

LOG_DIR = os.path.join(os.path.dirname(__file__), "logs")
os.makedirs(LOG_DIR, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(os.path.join(LOG_DIR, "pipeline.log")),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(__file__)
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
STAGING_DIR = os.path.join(BASE_DIR, "data", "staging")


def ingest():
    os.makedirs(STAGING_DIR, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    ingested = []

    for filename in os.listdir(RAW_DIR):
        src = os.path.join(RAW_DIR, filename)
        if not os.path.isfile(src):
            continue
        dest_name = f"{timestamp}_{filename}"
        dest = os.path.join(STAGING_DIR, dest_name)

        # using buffered copy so we don't choke on big files
        with open(src, "rb") as fsrc, open(dest, "wb") as fdst:
            shutil.copyfileobj(fsrc, fdst, length=64 * 1024 * 1024)

        ingested.append(dest_name)
        size_mb = os.path.getsize(dest) / (1024 * 1024)
        logger.info(f"Ingested {filename} -> {dest_name} ({size_mb:.1f} MB)")

    logger.info(f"Done. {len(ingested)} file(s) staged.")
    return ingested


if __name__ == "__main__":
    ingest()
