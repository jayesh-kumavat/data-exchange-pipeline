"""Validates the cleaned output file - schema, nulls, business rules."""
import logging
import pandas as pd
import os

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
TARGET_DIR = os.path.join(BASE_DIR, "data", "target")
CLEANED_FILE = os.path.join(TARGET_DIR, "orders_cleaned.csv")
CHUNK_SIZE = 100_000

REQUIRED_COLUMNS = ["order_id", "customer_name", "product", "quantity", "price", "order_date", "status"]


def validate():
    if not os.path.exists(CLEANED_FILE):
        logger.error("Cleaned file not found - did transform run?")
        return False

    total_rows = 0
    null_counts = {"order_id": 0, "customer_name": 0, "product": 0, "order_date": 0}
    neg_quantity = 0
    schema_ok = True
    missing = []

    for chunk in pd.read_csv(CLEANED_FILE, chunksize=CHUNK_SIZE):
        if total_rows == 0:
            missing = [c for c in REQUIRED_COLUMNS if c not in chunk.columns]
            if missing:
                schema_ok = False
        total_rows += len(chunk)
        for col in null_counts:
            null_counts[col] += chunk[col].isna().sum()
        neg_quantity += (chunk["quantity"] <= 0).sum()

    issues = []
    if not schema_ok:
        issues.append(f"Missing columns: {missing}")
    for col, cnt in null_counts.items():
        if cnt > 0:
            issues.append(f"{col} has {cnt} null(s)")
    if total_rows == 0:
        issues.append("File is empty")
    if neg_quantity > 0:
        issues.append(f"{neg_quantity} row(s) with quantity <= 0")

    # write report
    report_path = os.path.join(TARGET_DIR, "validation_report.txt")
    with open(report_path, "w") as f:
        f.write(f"Rows: {total_rows}\n")
        f.write(f"Status: {'FAILED' if issues else 'PASSED'}\n")
        for issue in issues:
            f.write(f"  - {issue}\n")

    if issues:
        logger.warning(f"Validation FAILED: {issues}")
        return False

    logger.info(f"Validation PASSED. {total_rows} rows clean.")
    return True


if __name__ == "__main__":
    validate()
