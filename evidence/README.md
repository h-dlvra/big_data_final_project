# Preuves d'exécution

Chaque capture doit montrer l'identifiant Onyxia (`user-...`) et la date/heure (horloge visible ou commande `date`).

| Fichier | Contenu |
|---|---|
| 01_bucket_bronze.png | `aws s3 ls s3://$BUCKET/defib/bronze/ --human-readable` + `date` |
| 02_extract_taille.png | Fin de `extract_raw.py` : nombre de lignes et taille brute (1 à 5 Mo) |
| 03_job_k8s.png | `kubectl get jobs,pods` + `kubectl logs job/defib-ingest-bronze` |
| 04_spark_execution.png | Journal de `pipeline_spark.py` : règles qualité, nombre de lignes, durées |
| 05_spark_gold.png | Tableau final affiché par Spark |
| 06_bucket_silver_gold.png | `aws s3 ls s3://$BUCKET/defib/ --recursive --human-readable` |
| 07_verification_duckdb.png | Sortie de `verify_duckdb.py` avec « OK » |
| 08_benchmark.png | Tableau pandas / DuckDB / Spark pour x1, x10, x100 |
| 09_onyxia_explorateur.png | Explorateur de fichiers Onyxia sur `defib/` (ID visible) |
