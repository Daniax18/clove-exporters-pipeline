"""Ingestion UN Comtrade → DuckDB (couche bronze).

Périmètre : girofle entier (HS 090710), grain mensuel, exportations + importations (miroir).

Usage :
    python ingestion/comtrade_pipeline.py          # fenêtre glissante (3 dernières années)
    python ingestion/comtrade_pipeline.py --full   # chargement initial (2012 → aujourd'hui)
"""
import sys
import time
from datetime import date

import dlt
from dlt.sources.helpers import requests  # requests avec retries automatiques

URL = "https://comtradeapi.un.org/data/v1/get/C/M/HS"  # C = biens, M = mensuel, HS = nomenclature
START_YEAR = 2012   # le code 090710 n'existe que depuis HS2012
WINDOW_YEARS = 3    # fenêtre glissante : déclarations tardives + révisions

BASE_PARAMS = {
    "cmdCode": "090710",   # girofle entier uniquement
    "flowCode": "X,M",     # exportations + importations (pour le miroir)
    "customsCode": "C00",  # total toutes procédures douanières
    "motCode": "0",        # total tous modes de transport
    "partner2Code": "0",   # pas de ventilation par 2e partenaire
    "includeDesc": "true", # noms des pays et du produit
}


@dlt.resource(
    name="comtrade_clove_monthly",
    write_disposition="merge",
    primary_key=["period", "reporter_code", "partner_code", "flow_code", "cmd_code"],
    columns={
        "period": {"data_type": "text"},    # "202301" reste du texte
        "cmd_code": {"data_type": "text"},  # garde le format "090710"
    },
)
def comtrade_clove_monthly(years: list[int]):
    """Un appel API par année, qui couvre les 12 mois."""
    api_key = dlt.secrets["sources.comtrade.api_key"]
    headers = {"Ocp-Apim-Subscription-Key": api_key}

    for year in years:
        periods = ",".join(f"{year}{m:02d}" for m in range(1, 13))
        resp = requests.get(URL, params={**BASE_PARAMS, "period": periods}, headers=headers, timeout=120)
        resp.raise_for_status()
        rows = resp.json().get("data") or []
        print(f"  {year} : {len(rows)} lignes")
        yield rows
        time.sleep(2)  # on reste courtois avec l'API


def years_to_load(full: bool) -> list[int]:
    current = date.today().year
    start = START_YEAR if full else current - WINDOW_YEARS + 1
    return list(range(start, current + 1))


if __name__ == "__main__":
    full = "--full" in sys.argv
    years = years_to_load(full)
    print(f"Mode {'FULL' if full else 'FENÊTRE'} : années {years[0]} → {years[-1]}")

    pipeline = dlt.pipeline(
        pipeline_name="comtrade_clove",
        destination=dlt.destinations.duckdb("data/cloveimport.duckdb"),
        dataset_name="raw",
    )
    load_info = pipeline.run(comtrade_clove_monthly(years))
    print(load_info)