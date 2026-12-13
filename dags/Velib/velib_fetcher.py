import glob
import json
import os
from pathlib import Path

import requests

# <airflow project folder>/datalake  (dags/lib/this_file.py -> 3 levels up)
DATALAKE = str(Path(__file__).resolve().parents[2] / "datalake")
VELIB = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"
WEATHER = "https://api.open-meteo.com/v1/forecast?latitude=48.85&longitude=2.35&current=temperature_2m,precipitation&hourly=temperature_2m,precipitation&forecast_days=1"

# task name -> (url, group = source system, table = data object)
SOURCES = {
    "stations": (f"{VELIB}/station_information.json", "velib", "Station"),
    "status": (f"{VELIB}/station_status.json", "velib", "StationStatus"),
    "weather": (WEATHER, "openmeteo", "Weather"),
}


def get_run_time(kwargs):
    # the run's slot, NOT the system clock (fallback is for manual runs on Airflow 3)
    return kwargs.get("logical_date") or kwargs["dag_run"].run_after


def fetch_to_raw(url, group, table, **kwargs):
    run_time = get_run_time(kwargs)
    r = requests.get(url, timeout=30)
    r.raise_for_status()  # fail loudly on 404 / 502
    folder = f"{DATALAKE}/raw/{group}/{table}/{run_time:%Y%m%d}"
    os.makedirs(folder, exist_ok=True)
    with open(f"{folder}/{run_time:%H%M}.json", "w") as f:  # same slot -> overwritten, no duplicates
        json.dump(r.json(), f)


def check_raw_files(expected, **kwargs):
    run_time = get_run_time(kwargs)