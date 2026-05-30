#!/bin/bash
set -e
cd "$(dirname "$0")"

echo "Starting pipeline..."
python data_ingest.py
python data_transform.py
python data_validate.py
python load_to_target.py
echo "Done."
