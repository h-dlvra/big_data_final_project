# Defibrillators per inhabitant in Occitanie

## Authors

- De Oliveira Hugo
- Martin Brieuc

## Dataset

| | Géo'DAE, national defibrillator database | Communes and legal population |
|---|---|---|
| Producer | French Ministry of Health | INSEE, through the API Géo (Etalab) |
| URL | https://www.data.gouv.fr/datasets/geodae-base-nationale-des-defibrillateurs | https://geo.api.gouv.fr/communes?codeRegion=76 |
| License | Licence Ouverte 2.0 | Licence Ouverte 2.0 |
| Downloaded on | 2026-12-10 | 2026-12-10 |
| Raw file | `geodae_occitanie.csv`, 2.85 MB, 18,472 rows | `communes_occitanie.json`, 0.45 MB, 4,446 communes |

Total raw size: **3.31 MB**. The national file (~78 MB) is above the 5 MB limit, so `src/extract_raw.py` keeps the rows of the 13 départements of Occitanie and a subset of columns, without changing any value.

## Problem statement

Which départements of Occitanie have the fewest working defibrillators (AED) per inhabitant? We count the AEDs marked as working in Géo'DAE, after removing duplicates and mobile units, and divide by the INSEE legal population. DuckDB recomputes the result independently to check it.

## S3 paths

Bucket: `user-<id>` (= `$KUBERNETES_NAMESPACE`)

| Layer | Prefix | Content |
|---|---|---|
| Raw | `defib/bronze/` | `geodae_occitanie.csv`, `communes_occitanie.json`, `_manifest.json` |
| Clean | `defib/silver/` | `dae/`, `communes/` (Parquet), `quality_report/` (CSV) |
| Result | `defib/gold/` | `dae_par_departement/` (Parquet), `dae_par_departement_csv/`, `dae_par_commune/` |

## Run on Onyxia

1. Start a **vscode-pyspark** service with a 3500Mi memory limit.
2. If the S3 credentials have expired, copy the script from *My account > Storage connection* and paste it in the service terminal.
3. In the terminal:

```bash
git clone https://github.com/h-dlvra/big_data_final_project.git && cd big_data_final_project
pip install --user duckdb pandas
eval "$(aws configure export-credentials --profile default --format env)"
export SPARK_MASTER='local[2]' SPARK_DRIVER_MEMORY=1g
./src/run_all.sh
python3 src/benchmark.py --raw data/raw/geodae_occitanie.csv --factors 1 10 30
```

`run_all.sh` runs extraction, upload to bronze, Spark (silver and gold), the DuckDB check, and lists the bucket. Each step writes a log in `logs/`.
