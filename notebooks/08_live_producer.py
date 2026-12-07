# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Producteur temps réel
# MAGIC À chaque exécution (toutes les 15 min via le job `AirQuality_Live`) :
# MAGIC - dernières valeurs de chaque station OpenAQ (`/v3/locations/{id}/latest`) ;
# MAGIC - météo actuelle Open-Meteo (`current=`, mise à jour toutes les 15 min) ;
# MAGIC - écrit un fichier JSON Lines par source dans `raw_landing/live/…`, consommé ensuite par Auto Loader (09).
# MAGIC
# MAGIC Prérequis : avoir lancé une fois `01_ingestion_bronze` (liste des stations et capteurs).

# COMMAND ----------

import requests, time, json
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "tp_decisionnel_dbx_projet_collab")
dbutils.widgets.text("max_stations", "60")
CATALOG = dbutils.widgets.get("catalog")
MAX_STATIONS = int(dbutils.widgets.get("max_stations"))
LIVE = f"/Volumes/{CATALOG}/bronze/raw_landing/live"
HEADERS = {"X-API-Key": dbutils.secrets.get("air_quality", "openaq_api_key")}
BASE = "https://api.openaq.org/v3"

RUN_TS = datetime.now(timezone.utc)
RUN_ID = RUN_TS.strftime("%Y%m%dT%H%M%S")
for sub in ["openaq", "meteo", "_checkpoints", "_schemas"]:
    dbutils.fs.mkdirs(f"{LIVE}/{sub}")

# COMMAND ----------

# Capteurs connus (issus de l'ingestion batch) : sensor_id -> polluant, station, ville
sensors = (spark.table(f"{CATALOG}.bronze.openaq_locations_raw")
           .selectExpr("CAST(location_id AS INT) AS location_id", "CAST(sensor_id AS INT) AS sensor_id",
                       "parameter_name", "parameter_units", "city_query",
                       "CAST(latitude AS DOUBLE) AS lat", "CAST(longitude AS DOUBLE) AS lon")
           .dropDuplicates(["sensor_id"]).toPandas())
SENSOR = {int(r.sensor_id): r for r in sensors.itertuples()}
locations = sensors.drop_duplicates("location_id").head(MAX_STATIONS)
print(f"{len(SENSOR)} capteurs, {len(locations)} stations interrogées")

def get(url, params=None):
    for _ in range(3):
        r = requests.get(url, headers=HEADERS, params=params, timeout=30)
        if r.status_code == 429:
            time.sleep(30); continue
        if r.status_code == 404:
            return {"results": []}
        r.raise_for_status(); time.sleep(1.05)   # 60 req/min max
        return r.json()
    return {"results": []}

# COMMAND ----------

# OpenAQ : dernières mesures par station
aq = []
for loc in locations.itertuples():
    for m in get(f"{BASE}/locations/{int(loc.location_id)}/latest").get("results", []):
        s = SENSOR.get(m.get("sensorsId"))
        if s is None or m.get("value") is None:
            continue   # capteur hors périmètre (pm25, pm10, no2, o3)
        aq.append({"sensor_id": int(m["sensorsId"]), "location_id": int(loc.location_id),
                   "city": s.city_query, "parameter_name": s.parameter_name, "units": s.parameter_units,
                   "value": float(m["value"]), "measured_at": m["datetime"]["utc"],
                   "fetched_at": RUN_TS.isoformat(), "run_id": RUN_ID})
dbutils.fs.put(f"{LIVE}/openaq/latest_{RUN_ID}.json", "\n".join(json.dumps(r) for r in aq), True)
print(f"OpenAQ : {len(aq)} mesures")

# COMMAND ----------

# Open-Meteo : météo actuelle par ville (pas de clé)
cities = sensors.groupby("city_query")[["lat", "lon"]].mean()
wx = []
for city, c in cities.iterrows():
    r = requests.get("https://api.open-meteo.com/v1/forecast", timeout=30, params={
        "latitude": round(c.lat, 4), "longitude": round(c.lon, 4), "timezone": "UTC",
        "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation"}).json()
    cur = r["current"]
    wx.append({"city": city, "observed_at": cur["time"] + ":00Z",
               "temperature_c": cur["temperature_2m"], "humidity_pct": cur["relative_humidity_2m"],
               "wind_speed_kmh": cur["wind_speed_10m"], "precipitation_mm": cur["precipitation"],
               "fetched_at": RUN_TS.isoformat(), "run_id": RUN_ID})
dbutils.fs.put(f"{LIVE}/meteo/current_{RUN_ID}.json", "\n".join(json.dumps(r) for r in wx), True)
print(f"Open-Meteo : {len(wx)} villes")
