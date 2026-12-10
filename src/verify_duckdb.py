#!/usr/bin/env python3
import argparse
import os
import sys
import time

import duckdb

SQL = """
WITH raw AS (
  SELECT * FROM read_csv('{base}/bronze/geodae_occitanie.csv', delim=';', quote='"', escape='"',
                         header=true, all_varchar=true, ignore_errors=true, strict_mode=false)
),
t AS (
  SELECT DISTINCT ON (c_gid) c_gid,
    upper(trim(c_com_insee)) AS insee,
    TRY_CAST(replace(trim(c_lat_coor1), ',', '.') AS DOUBLE) AS la,
    TRY_CAST(replace(trim(c_long_coor1), ',', '.') AS DOUBLE) AS lo,
    trim(c_etat_fonct) AS etat, trim(c_doublon) AS doublon, trim(c_dae_mobile) AS mobile,
    substr(trim(c_com_cp), 1, 2) AS dept_cp
  FROM raw ORDER BY c_gid
),
c AS (
  SELECT *,
    CASE WHEN regexp_matches(insee, '^(\\d{{5}}|2[AB]\\d{{3}})$') THEN substr(insee, 1, 2) ELSE dept_cp END AS dept,
    CASE WHEN lo BETWEEN 42.2 AND 45.2 AND la BETWEEN -0.5 AND 5.0
          AND NOT (la BETWEEN 42.2 AND 45.2 AND lo BETWEEN -0.5 AND 5.0) THEN lo ELSE la END AS lat,
    CASE WHEN lo BETWEEN 42.2 AND 45.2 AND la BETWEEN -0.5 AND 5.0
          AND NOT (la BETWEEN 42.2 AND 45.2 AND lo BETWEEN -0.5 AND 5.0) THEN la ELSE lo END AS lon
  FROM t
),
ok AS (
  SELECT * FROM c
  WHERE etat = 'En fonctionnement'
    AND coalesce(doublon, 'f') NOT IN ('t', 'true', 'True', '1')
    AND coalesce(mobile, 'f') NOT IN ('t', 'true', 'True', '1')
    AND dept IN ('09','11','12','30','31','32','34','46','48','65','66','81','82')
),
dedup AS (
  SELECT * FROM ok
  QUALIFY NOT (lat BETWEEN 42.2 AND 45.2 AND lon BETWEEN -0.5 AND 5.0)
       OR lat IS NULL OR lon IS NULL
       OR row_number() OVER (PARTITION BY insee, floor(lat * 10000 + 0.5), floor(lon * 10000 + 0.5)
                             ORDER BY TRY_CAST(c_gid AS BIGINT)) = 1
),
pop AS (
  SELECT codeDepartement AS dept, sum(coalesce(population, 0)) AS population
  FROM read_json_auto('{base}/bronze/communes_occitanie.json') GROUP BY 1
)
SELECT p.dept, coalesce(d.n, 0) AS nb_dae_duckdb, p.population AS population_duckdb,
       round(coalesce(d.n, 0) * 10000.0 / p.population, 2) AS dae_pour_10k_duckdb
FROM pop p LEFT JOIN (SELECT dept, count(*) AS n FROM dedup GROUP BY 1) d USING (dept)
ORDER BY dae_pour_10k_duckdb
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    base = ap.parse_args().base.rstrip("/")
    con = duckdb.connect()
    if base.startswith("s3://"):
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute("""CREATE OR REPLACE SECRET s3_projet (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?,
                       ENDPOINT ?, URL_STYLE 'path', REGION ?)""".replace("?", "'{}'").format(
            os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
            os.environ.get("AWS_SESSION_TOKEN", ""), os.environ["AWS_S3_ENDPOINT"],
            os.environ.get("AWS_DEFAULT_REGION", "us-east-1")))
    t0 = time.time()
    duck = con.execute(SQL.format(base=base)).df()
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] DuckDB {duckdb.__version__} : recalcul en {time.time()-t0:.2f} s")
    gold = con.execute(f"SELECT dept, departement, nb_dae, population, dae_pour_10k_hab "
                       f"FROM read_parquet('{base}/gold/dae_par_departement/*.parquet')").df()
    cmp = gold.merge(duck, on="dept", how="outer")
    cmp["ecart_dae"] = cmp["nb_dae"] - cmp["nb_dae_duckdb"]
    cmp["ecart_pop"] = cmp["population"] - cmp["population_duckdb"]
    print(cmp.sort_values("dae_pour_10k_hab").to_string(index=False))
    if (cmp["ecart_dae"].fillna(1) != 0).any() or (cmp["ecart_pop"].fillna(1) != 0).any():
        print("ÉCHEC : Spark et DuckDB ne donnent pas le même résultat")
        sys.exit(1)
    print("OK : DuckDB retrouve exactement le résultat de Spark pour les 13 départements")


if __name__ == "__main__":
    main()
