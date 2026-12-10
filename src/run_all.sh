#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export BUCKET="${BUCKET:-$KUBERNETES_NAMESPACE}"
mkdir -p logs data
step() { echo "=== $(date '+%Y-%m-%d %H:%M:%S %Z') | $KUBERNETES_NAMESPACE | $1"; }

step "1. Extraction des données brutes"
python3 src/extract_raw.py --out data/raw 2>&1 | tee logs/01_extract.log

step "2. Dépôt dans S3 (bronze)"
aws s3 --profile default cp data/raw/ "s3://$BUCKET/defib/bronze/" --recursive 2>&1 | tee logs/02_upload.log
aws s3 --profile default ls "s3://$BUCKET/defib/bronze/" --recursive --human-readable | tee -a logs/02_upload.log

step "3. Spark : bronze -> silver -> gold"
python3 src/pipeline_spark.py --base "s3a://$BUCKET/defib" 2>&1 | grep --line-buffered -v WARN | tee logs/03_spark.log

step "4. Vérification indépendante avec DuckDB"
python3 src/verify_duckdb.py --base "s3://$BUCKET/defib" 2>&1 | tee logs/04_verify.log

step "5. Contenu final du bucket"
aws s3 --profile default ls "s3://$BUCKET/defib/" --recursive --human-readable | tee logs/05_bucket.log
step "Terminé"
