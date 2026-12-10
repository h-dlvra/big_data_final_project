#!/usr/bin/env python3
import argparse
import time

from pyspark.sql import functions as F, types as T, Window

from spark_session import get_spark

DEPTS = {"09": "Ariège", "11": "Aude", "12": "Aveyron", "30": "Gard", "31": "Haute-Garonne",
         "32": "Gers", "34": "Hérault", "46": "Lot", "48": "Lozère", "65": "Hautes-Pyrénées",
         "66": "Pyrénées-Orientales", "81": "Tarn", "82": "Tarn-et-Garonne"}
LAT_MIN, LAT_MAX, LON_MIN, LON_MAX = 42.2, 45.2, -0.5, 5.0


def log(step, t0):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {step} ({time.time() - t0:.1f} s)", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    base = ap.parse_args().base.rstrip("/")
    t0 = time.time()
    spark = get_spark("defib-occitanie-pipeline")
    log(f"Spark {spark.version} démarré, base = {base}", t0)

    header = spark.read.option("header", True).option("sep", ";").csv(f"{base}/bronze/geodae_occitanie.csv").columns
    schema = T.StructType([T.StructField(c, T.StringType()) for c in header]
                          + [T.StructField("_corrupt", T.StringType())])
    bronze = (spark.read.schema(schema)
              .option("header", True).option("sep", ";").option("multiLine", True)
              .option("escape", '"').option("mode", "PERMISSIVE")
              .option("columnNameOfCorruptRecord", "_corrupt")
              .csv(f"{base}/bronze/geodae_occitanie.csv")).cache()
    n_bronze = bronze.count()
    log(f"bronze : {n_bronze} lignes, {len(header)} colonnes", t0)

    communes_raw = spark.read.option("multiLine", True).json(f"{base}/bronze/communes_occitanie.json")
    communes = (communes_raw.select(F.col("code").alias("insee"), F.col("nom").alias("commune"),
                                    F.col("codeDepartement").alias("dept"),
                                    F.col("population").cast("long").alias("population")))
    n_communes_null_pop = communes.filter(F.col("population").isNull()).count()
    communes = communes.fillna({"population": 0}).cache()
    log(f"communes : {communes.count()} lignes", t0)

    quality = []

    def record(rule, df, treatment):
        n = df.count()
        ex = ", ".join(r[0] or "?" for r in df.select("c_gid").limit(3).collect())
        quality.append((rule, n, treatment, ex))
        print(f"  qualité | {rule} : {n} lignes -> {treatment} (ex. {ex})", flush=True)

    record("Ligne CSV mal formée (nombre de colonnes)", bronze.filter(F.col("_corrupt").isNotNull()),
           "ligne supprimée")
    df = bronze.filter(F.col("_corrupt").isNull()).drop("_corrupt")

    for c in df.columns:
        df = df.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))

    record("Identifiant c_gid en double (même ligne exportée 2 fois)",
           df.withColumn("_n", F.count("*").over(Window.partitionBy("c_gid"))).filter("_n > 1"),
           "une seule ligne gardée")
    df = df.dropDuplicates(["c_gid"])

    for src, dst in (("c_lat_coor1", "lat"), ("c_long_coor1", "lon")):
        df = df.withColumn(dst, F.regexp_replace(F.col(src), ",", ".").cast("double"))
    record("Coordonnées absentes ou non numériques", df.filter(F.col("lat").isNull() | F.col("lon").isNull()),
           "gardée pour le comptage (le département vient du code INSEE)")
    in_box = lambda la, lo: la.between(LAT_MIN, LAT_MAX) & lo.between(LON_MIN, LON_MAX)
    swapped = in_box(F.col("lon"), F.col("lat")) & ~in_box(F.col("lat"), F.col("lon"))
    record("Latitude et longitude inversées", df.filter(swapped), "valeurs échangées")
    df = (df.withColumn("coord_swapped", swapped)
          .withColumn("_lat", F.when(swapped, F.col("lon")).otherwise(F.col("lat")))
          .withColumn("lon", F.when(swapped, F.col("lat")).otherwise(F.col("lon")))
          .withColumn("lat", F.col("_lat")).drop("_lat"))
    record("Coordonnées hors d'Occitanie (0/0, autre région, erreur de saisie)",
           df.filter(F.col("lat").isNotNull() & ~in_box(F.col("lat"), F.col("lon"))),
           "coordonnées mises à NULL, ligne gardée")
    df = df.withColumn("coord_ok", F.coalesce(in_box(F.col("lat"), F.col("lon")), F.lit(False)))
    df = (df.withColumn("lat", F.when(F.col("coord_ok"), F.col("lat")))
          .withColumn("lon", F.when(F.col("coord_ok"), F.col("lon"))))

    df = df.withColumn("insee", F.upper(F.col("c_com_insee")))
    valid_insee = F.col("insee").rlike(r"^(\d{5}|2[AB]\d{3})$")
    record("Code INSEE absent ou mal formé", df.filter(~F.coalesce(valid_insee, F.lit(False))),
           "département déduit du code postal")
    df = df.withColumn("dept_cp", F.substring(F.col("c_com_cp"), 1, 2))
    df = df.withColumn("dept", F.when(valid_insee, F.substring("insee", 1, 2)).otherwise(F.col("dept_cp")))
    record("Département du code INSEE différent de celui du code postal",
           df.filter(valid_insee & F.col("dept_cp").isNotNull() & (F.col("dept") != F.col("dept_cp"))),
           "le code INSEE fait foi")
    record("Hors Occitanie (seul le code postal était en Occitanie)",
           df.filter(~F.col("dept").isin(list(DEPTS)) | F.col("dept").isNull()), "ligne supprimée")
    df = df.filter(F.col("dept").isin(list(DEPTS)))
    def norm(c):
        c = F.translate(F.lower(c), "àâäéèêëîïôöùûüçœ", "aaaeeeeiioouuuco")
        return F.regexp_replace(F.regexp_replace(c, "[^a-z]", ""), "^saint|(?<=[a-z])saint", "st")
    cp_ref = communes_raw.select(F.col("code").alias("_code"), F.col("nom").alias("_nom"),
                                 F.explode("codesPostaux").alias("_cp"))
    by_name = cp_ref.select(F.col("_cp").alias("_cp1"), norm(F.col("_nom")).alias("_n1"),
                            F.col("_code").alias("_by_name")).dropDuplicates(["_cp1", "_n1"])
    by_cp = cp_ref.groupBy("_cp").agg(F.count("*").alias("_nb"), F.first("_code").alias("_by_cp")) \
        .filter("_nb = 1").drop("_nb")
    name_col = F.col("c_com_nom") if "c_com_nom" in df.columns else F.lit(None).cast("string")
    df = (df.withColumn("_n", norm(name_col))
          .join(by_name, (F.col("c_com_cp") == F.col("_cp1")) & (F.col("_n") == F.col("_n1")), "left")
          .drop("_cp1", "_n1")
          .join(by_cp, F.col("c_com_cp") == F.col("_cp"), "left").drop("_cp", "_n"))
    recovered = ~F.coalesce(valid_insee, F.lit(False)) & F.coalesce("_by_name", "_by_cp").isNotNull()
    record("Code INSEE absent mais retrouvé (code postal + nom de commune)", df.filter(recovered),
           "code INSEE complété pour le niveau commune")
    df = (df.withColumn("insee_commune", F.when(valid_insee, F.col("insee"))
                        .otherwise(F.coalesce("_by_name", "_by_cp")))
          .drop("_by_name", "_by_cp"))

    known = communes.select(F.col("insee").alias("_k"))
    record("Code INSEE inconnu du référentiel ou introuvable (commune fusionnée, faute de frappe)",
           df.join(known, df.insee_commune == known._k, "left_anti"), "compté au département, pas à une commune")
    df = (df.join(known, df.insee_commune == known._k, "left")
          .withColumn("insee_known", F.col("_k").isNotNull()).drop("_k"))

    flag = lambda c: F.coalesce(F.col(c).isin("t", "true", "True", "1"), F.lit(False))
    df = (df.withColumn("is_duplicate_flag", flag("c_doublon"))
          .withColumn("is_mobile", flag("c_dae_mobile"))
          .withColumn("is_working", F.col("c_etat_fonct") == "En fonctionnement"))
    record("Signalé comme doublon par le producteur (c_doublon)", df.filter("is_duplicate_flag"), "exclu du comptage")
    record("DAE mobile (dans un véhicule, sans adresse fixe)", df.filter("is_mobile"), "exclu du comptage")
    record("État différent de « En fonctionnement » (hors service, absent, inconnu)",
           df.filter(~F.coalesce(F.col("is_working"), F.lit(False))), "exclu du comptage")

    cand = df.filter("is_working AND NOT is_duplicate_flag AND NOT is_mobile AND coord_ok")
    grid = lambda c: F.floor(F.col(c) * 10000 + 0.5)
    w = Window.partitionBy("insee", grid("lat"), grid("lon")).orderBy(F.col("c_gid").cast("long"))
    cand = cand.withColumn("_rk", F.row_number().over(w))
    hidden = cand.filter("_rk > 1").select("c_gid").withColumn("is_hidden_duplicate", F.lit(True))
    record("Doublon non signalé (même commune, même point à 10 m près)", cand.filter("_rk > 1"),
           "exclu du comptage (on garde le plus petit c_gid)")
    df = df.join(hidden, "c_gid", "left").fillna({"is_hidden_duplicate": False})

    if "c_date_instal" in df.columns:
        d = F.to_date("c_date_instal")
        record("Date d'installation illisible ou dans le futur",
               df.filter(F.col("c_date_instal").isNotNull() & (d.isNull() | (d > F.current_date()))),
               "date mise à NULL")
        df = df.withColumn("date_instal", F.when(d <= F.current_date(), d))

    df = df.withColumn("is_counted", F.col("is_working") & ~F.col("is_duplicate_flag")
                       & ~F.col("is_mobile") & ~F.col("is_hidden_duplicate"))
    df = df.withColumn("is_counted", F.coalesce("is_counted", F.lit(False)))
    silver = df.drop("c_lat_coor1", "c_long_coor1").cache()
    n_silver, n_counted = silver.count(), silver.filter("is_counted").count()
    log(f"silver : {n_silver} lignes, dont {n_counted} DAE comptés", t0)
    silver.write.mode("overwrite").parquet(f"{base}/silver/dae")
    communes.write.mode("overwrite").parquet(f"{base}/silver/communes")
    qr = spark.createDataFrame(
        quality + [("Commune sans population dans le référentiel", n_communes_null_pop, "population = 0", "")],
        "regle string, lignes long, traitement string, exemples_c_gid string")
    qr.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{base}/silver/quality_report")
    log("silver écrit", t0)

    counted = silver.filter("is_counted")
    pop = communes.groupBy("dept").agg(F.sum("population").alias("population"),
                                        F.count("*").alias("nb_communes"))
    per_commune = (communes.join(counted.groupBy(F.col("insee_commune").alias("insee"))
                                 .agg(F.count("*").alias("nb_dae")), "insee", "left")
                   .fillna({"nb_dae": 0}))
    no_dae = (per_commune.groupBy("dept").agg(
        F.sum(F.when(F.col("nb_dae") == 0, 1).otherwise(0)).alias("communes_sans_dae"),
        F.sum(F.when(F.col("nb_dae") == 0, F.col("population")).otherwise(0)).alias("pop_communes_sans_dae")))
    dae = counted.groupBy("dept").agg(
        F.count("*").alias("nb_dae"),
        F.sum(F.when(F.col("c_acc_lib").isin("t", "true", "1"), 1).otherwise(0)).alias("nb_dae_acces_libre")
        if "c_acc_lib" in counted.columns else F.lit(None).cast("long").alias("nb_dae_acces_libre"))
    names = spark.createDataFrame(list(DEPTS.items()), "dept string, departement string")
    gold = (names.join(pop, "dept").join(dae, "dept", "left").join(no_dae, "dept", "left")
            .fillna({"nb_dae": 0})
            .withColumn("dae_pour_10k_hab", F.round(F.col("nb_dae") * 10000 / F.col("population"), 2))
            .withColumn("habitants_par_dae", F.round(F.col("population") / F.col("nb_dae"), 0))
            .withColumn("part_pop_sans_dae_pct",
                        F.round(F.col("pop_communes_sans_dae") * 100 / F.col("population"), 1))
            .withColumn("rang_moins_equipe", F.rank().over(Window.orderBy("dae_pour_10k_hab")))
            .orderBy("rang_moins_equipe"))
    gold.write.mode("overwrite").parquet(f"{base}/gold/dae_par_departement")
    gold.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{base}/gold/dae_par_departement_csv")
    per_commune.write.mode("overwrite").parquet(f"{base}/gold/dae_par_commune")
    log("gold écrit", t0)
    gold.show(truncate=False)
    print(f"Total Occitanie : {n_counted} DAE comptés pour "
          f"{gold.agg(F.sum('population')).first()[0]:,} habitants")
    spark.stop()


if __name__ == "__main__":
    main()
