# Défibrillateurs par habitant en Occitanie

## Auteurs

- NOM Prénom (binôme 1)
- NOM Prénom (binôme 2)

## Prérequis

- Un compte Onyxia avec le service **vscode-pyspark** (image `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`, limites `cpu: 2000m`, `memory: 2500Mi`) et le rôle Kubernetes admin du service.
- Le profil S3 `default` configuré (onglet *Mon compte > Connexion au stockage*, copier le script dans le terminal).
- `pip install --user duckdb pandas` (PySpark 4.1.1 et `aws` sont déjà dans l'image).

## Jeu de données

| | Géo'DAE, base nationale des défibrillateurs | Communes et population légale |
|---|---|---|
| Producteur | Ministère de la Santé | INSEE, via l'API Géo (Etalab) |
| URL | https://www.data.gouv.fr/datasets/geodae-base-nationale-des-defibrillateurs | https://geo.api.gouv.fr/communes?codeRegion=76 |
| Licence | Licence Ouverte 2.0 | Licence Ouverte 2.0 |
| Téléchargé le | AAAA-MM-JJ (voir `_manifest.json`) | AAAA-MM-JJ |
| Fichier brut | `geodae_occitanie.csv`, X,X Mo, N lignes | `communes_occitanie.json`, X,X Mo, N communes |

Le fichier national (~78 Mo) dépasse la limite de 5 Mo : `src/extract_raw.py` garde les lignes des 13 départements d'Occitanie et une sélection de colonnes, sans modifier aucune valeur. Total brut : **X,X Mo**.

## Problématique

Quels départements d'Occitanie ont le moins de défibrillateurs (DAE) en état de marche par habitant ? Nous comptons les DAE déclarés « En fonctionnement » dans Géo'DAE, après suppression des doublons et des appareils mobiles, et les rapportons à la population légale INSEE. Le résultat est vérifié par un second calcul indépendant (DuckDB).

## Chemins S3

Bucket : `user-<identifiant>` (= `$KUBERNETES_NAMESPACE`)

| Couche | Préfixe | Contenu |
|---|---|---|
| Brut | `defib/bronze/` | `geodae_occitanie.csv`, `communes_occitanie.json`, `_manifest.json` |
| Nettoyé | `defib/silver/` | `dae/`, `communes/` (Parquet), `quality_report/` (CSV) |
| Résultat | `defib/gold/` | `dae_par_departement/` (Parquet), `dae_par_departement_csv/`, `dae_par_commune/` |

## Reproduction

Dans le terminal du service vscode-pyspark :

```bash
git clone https://github.com/<compte>/bigdata_project.git && cd bigdata_project
pip install --user duckdb pandas
./src/run_all.sh            # étapes 1 à 5, journaux horodatés dans logs/
```

Étape par étape (même chose) :

```bash
export BUCKET=$KUBERNETES_NAMESPACE
python3 src/extract_raw.py --out data/raw                                    # 1. extraction (1 à 5 Mo)
aws s3 --profile default cp data/raw/ s3://$BUCKET/defib/bronze/ --recursive  # 2. dépôt bronze
python3 src/pipeline_spark.py --base s3a://$BUCKET/defib                    # 3. Spark silver + gold
python3 src/verify_duckdb.py  --base s3://$BUCKET/defib                     # 4. vérification DuckDB
python3 src/benchmark.py --raw data/raw/geodae_occitanie.csv --factors 1 10 100  # 5. mesures
```

Variante de l'étape 1-2 dans le cluster, avec un Job Kubernetes :

```bash
export S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile default || echo "https://$AWS_S3_ENDPOINT")
kubectl create configmap defib-code --from-file=src/extract_raw.py
kubectl create configmap s3-config --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile default)" --from-literal=LAB_BUCKET_NAME="$BUCKET"
aws configure export-credentials --profile default --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials --from-env-file=s3.env && rm s3.env
kubectl apply -f k8s/job-ingest-bronze.yaml
kubectl wait --for=condition=complete job/defib-ingest-bronze --timeout=600s && kubectl logs job/defib-ingest-bronze
```

**Reprise** : chaque étape lit la précédente dans S3 et écrit en `overwrite`, on peut relancer n'importe quelle étape seule. `ExpiredToken` : redémarrer le service (identifiants S3 temporaires) puis relancer l'étape. Job déjà existant : `kubectl delete job defib-ingest-bronze` avant de le relancer.
