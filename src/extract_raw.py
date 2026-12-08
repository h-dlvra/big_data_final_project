#!/usr/bin/env python3
"""Étape 1 : construit les données brutes (bronze) du projet, entre 1 et 5 Mo au total.

Sources (Licence Ouverte 2.0) :
- Géo'DAE, base nationale des défibrillateurs (ministère de la Santé), data.gouv.fr.
  Le fichier national (geodae.csv, ~78 Mo) dépasse la limite de 5 Mo du projet : on garde
  les lignes des départements d'Occitanie et une sélection de colonnes. AUCUNE valeur n'est
  modifiée : les lignes gardées sont recopiées telles quelles (avec leurs erreurs).
- API Géo (geo.api.gouv.fr) : communes d'Occitanie et leur population légale INSEE.

Usage : python3 src/extract_raw.py --out data/raw
"""
import argparse
import csv
import io
import json
import os
import sys
import urllib.request
from datetime import datetime, timezone

GEODAE_URL = "https://www.data.gouv.fr/api/1/datasets/r/edb6a9e1-2f16-4bbf-99e7-c3eb6b90794c"
REGION_CODE = "76"  # Occitanie
DEPTS = ["09", "11", "12", "30", "31", "32", "34", "46", "48", "65", "66", "81", "82"]
COMMUNES_URL = (
    "https://geo.api.gouv.fr/communes?codeRegion=" + REGION_CODE
    + "&fields=nom,code,codesPostaux,codeDepartement,population&format=json"
)
MIN_BYTES, MAX_BYTES = 1_000_000, 5_000_000

# Colonnes gardées, par ordre d'importance. Si le total dépasse 5 Mo, on retire
# les dernières colonnes « confort » une par une (les colonnes CORE ne sont jamais retirées).
CORE = ["c_gid", "c_com_insee", "c_com_cp", "c_lat_coor1", "c_long_coor1",
        "c_etat_fonct", "c_doublon", "c_dae_mobile"]
EXTRA = ["c_com_nom", "c_acc_lib", "c_acc", "c_date_instal", "c_disp_j", "c_disp_h",
         "c_etat_valid", "c_nom", "c_expt_rais"]

UA = {"User-Agent": "ece-bigdata-student-project"}


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=600) as r:
        return r.read()


def in_scope(row):
    """Ligne gardée si le code INSEE OU le code postal pointe vers un département d'Occitanie.
    Filtre volontairement large : les incohérences restent dans le brut pour le nettoyage."""
    insee = (row.get("c_com_insee") or "").strip()
    cp = (row.get("c_com_cp") or "").strip()
    return insee[:2] in DEPTS or cp[:2] in DEPTS


def write_csv(rows, cols, path):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
        w.writerow(cols)
        for r in rows:
            w.writerow([r.get(c, "") for c in cols])
    return os.path.getsize(path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--geodae-file", help="geodae.csv déjà téléchargé (sinon téléchargement)")
    ap.add_argument("--communes-file", help="JSON des communes déjà téléchargé (sinon API Géo)")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")

    raw = open(a.geodae_file, "rb").read() if a.geodae_file else fetch(GEODAE_URL)
    print(f"Géo'DAE national : {len(raw):,} octets téléchargés")
    text = raw.decode("utf-8-sig", errors="replace")
    head = text[: text.find("\n")]
    delim = ";" if head.count(";") > head.count(",") else ","
    reader = csv.DictReader(io.StringIO(text, newline=""), delimiter=delim)
    cols_available = reader.fieldnames
    missing = [c for c in CORE if c not in cols_available]
    if missing:
        sys.exit(f"Colonnes attendues absentes du fichier : {missing}. Colonnes : {cols_available}")
    rows_total, rows = 0, []
    for row in reader:
        rows_total += 1
        if in_scope(row):
            rows.append(row)
    print(f"Lignes nationales : {rows_total:,} ; lignes gardées (Occitanie) : {len(rows):,}")

    communes = open(a.communes_file, "rb").read() if a.communes_file else fetch(COMMUNES_URL)
    communes_path = os.path.join(a.out, "communes_occitanie.json")
    with open(communes_path, "wb") as f:
        f.write(communes)
    n_communes = len(json.loads(communes))
    print(f"Communes (API Géo) : {n_communes:,}, {len(communes):,} octets")

    cols = CORE + [c for c in EXTRA if c in cols_available]
    dae_path = os.path.join(a.out, "geodae_occitanie.csv")
    while True:
        size = write_csv(rows, cols, dae_path) + len(communes)
        if size <= MAX_BYTES or len(cols) == len(CORE):
            break
        print(f"Total {size:,} o > 5 Mo : on retire la colonne {cols[-1]}")
        cols = cols[:-1]
    if not MIN_BYTES <= size <= MAX_BYTES:
        sys.exit(f"Taille brute {size:,} o hors de [1 Mo ; 5 Mo] : ajuster DEPTS ou les colonnes")

    meta = {
        "download_utc": started,
        "geodae_url": GEODAE_URL,
        "geodae_national_bytes": len(raw),
        "geodae_national_rows": rows_total,
        "geodae_kept_rows": len(rows),
        "geodae_kept_columns": cols,
        "communes_url": COMMUNES_URL,
        "communes_rows": n_communes,
        "raw_total_bytes": size,
        "departements": DEPTS,
    }
    with open(os.path.join(a.out, "_manifest.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2, ensure_ascii=False)
    print(json.dumps(meta, indent=2, ensure_ascii=False))
    print(f"OK : données brutes = {size:,} octets ({size/1e6:.2f} Mo)")


if __name__ == "__main__":
    main()
