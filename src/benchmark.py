#!/usr/bin/env python3
import argparse
import os
import tempfile
import time

import duckdb
import pandas as pd

from spark_session import get_spark


def make_scaled(raw, factor, tmp):
    if factor == 1:
        return raw
    out = os.path.join(tmp, f"x{factor}.csv")
    with open(raw, encoding="utf-8") as f:
        header, body = f.readline(), f.read()
    with open(out, "w", encoding="utf-8") as f:
        f.write(header)
        for _ in range(factor):
            f.write(body)
    return out


def timed(fn):
    t = time.time()
    fn()
    return round(time.time() - t, 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True)
    ap.add_argument("--factors", type=int, nargs="+", default=[1, 10, 100])
    a = ap.parse_args()
    spark = get_spark("defib-benchmark")
    rows = []
    spark.range(10).count()
    with tempfile.TemporaryDirectory() as tmp:
        for k in a.factors:
            path = make_scaled(a.raw, k, tmp)
            size = os.path.getsize(path) / 1e6

            def run_pandas():
                df = pd.read_csv(path, sep=";", dtype=str)
                df = df[df.c_etat_fonct == "En fonctionnement"]
                df.groupby(df.c_com_insee.str[:2]).size()

            def run_duckdb():
                duckdb.sql(f"""SELECT substr(c_com_insee,1,2) d, count(*) FROM read_csv('{path}', delim=';',
                    all_varchar=true, ignore_errors=true) WHERE c_etat_fonct='En fonctionnement' GROUP BY 1""").fetchall()

            def run_spark():
                df = spark.read.option("header", True).option("sep", ";").option("multiLine", True).csv(path)
                (df.filter("c_etat_fonct = 'En fonctionnement'")
                 .groupBy(df.c_com_insee.substr(1, 2)).count().collect())

            r = {"facteur": k, "taille_Mo": round(size, 1), "pandas_s": timed(run_pandas),
                 "duckdb_s": timed(run_duckdb), "spark_s": timed(run_spark)}
            print(r, flush=True)
            rows.append(r)
    print(pd.DataFrame(rows).to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
