# Databricks notebook source
# MAGIC %md
# MAGIC # 00b · Génération du référentiel `stations_cities.csv` (avec défauts de qualité)
# MAGIC Récupère les stations OpenAQ autour de chaque ville, puis injecte volontairement des défauts
# MAGIC (doublons, casse, dates invalides, nombres mal formés, pays sous deux formes) et dépose le CSV
# MAGIC dans `raw_landing/stations_csv/`. À lancer une fois, après `00_setup` et avant `01_ingestion_bronze`.
# MAGIC
# MAGIC Les `station_id` du CSV sont les `locations.id` d'OpenAQ, donc la jointure Silver fonctionne.

# COMMAND ----------

import requests, time, random, csv, io

dbutils.widgets.text("catalog", "tp_decisionnel_dbx_projet_collab")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/bronze/raw_landing"
HEADERS = {"X-API-Key": dbutils.secrets.get("air_quality", "openaq_api_key")}
BASE = "https://api.openaq.org/v3"
POLLUTANTS = {"pm25", "pm10", "no2", "o3"}

# Mêmes villes que 01_ingestion_bronze (ville -> coordonnées, pays, région, population)
CITIES = {
    "Paris":     (48.8566, 2.3522, "France", "Ile-de-France", 2148000),
    "Lyon":      (45.7640, 4.8357, "France", "Auvergne-Rhone-Alpes", 522000),
    "Marseille": (43.2965, 5.3698, "France", "Provence-Alpes-Cote d'Azur", 873000),
    "Madrid":    (40.4168, -3.7038, "Spain", "Comunidad de Madrid", 3305000),
    "Barcelona": (41.3874, 2.1686, "Spain", "Catalonia", 1620000),
    "Berlin":    (52.5200, 13.4050, "Germany", "Berlin", 3645000),
    "Milan":     (45.4642, 9.1900, "Italy", "Lombardy", 1372000),
    "Tunis":     (36.8065, 10.1815, "Tunisia", "Tunis", 638000),
}
ISO = {"France": "FR", "Spain": "ES", "Germany": "DE", "Italy": "IT", "Tunisia": "TN"}

# COMMAND ----------

def get(url, params=None):
    for _ in range(5):
        r = requests.get(url, headers=HEADERS, params=params, timeout=30)
        if r.status_code == 429:
            time.sleep(60); continue
        r.raise_for_status(); time.sleep(1.1)
        return r.json()
    raise RuntimeError(f"Echec après 5 essais : {url}")

clean = {}
for city, (lat, lon, country, region, pop) in CITIES.items():
    data = get(f"{BASE}/locations", {"coordinates": f"{lat},{lon}", "radius": 25000, "limit": 100})
    for loc in data["results"]:
        if not any(s["parameter"]["name"] in POLLUTANTS for s in loc.get("sensors", [])):
            continue
        first = (loc.get("datetimeFirst") or {}).get("utc") or ""
        clean[loc["id"]] = {
            "station_id": loc["id"], "station_name": loc["name"], "city": city,
            "country": ISO[country], "region": region,
            "latitude": f'{loc["coordinates"]["latitude"]:.4f}',
            "longitude": f'{loc["coordinates"]["longitude"]:.4f}',
            "population": str(pop), "commissioning_date": first[:10],
        }
rows = list(clean.values())
print(f"{len(rows)} stations propres récupérées")

# COMMAND ----------

# Injection des défauts (graine fixe : le CSV est reproductible)
random.seed(42)
def to_dmy(d):  # 2021-03-01 -> 01/03/2021
    return f"{d[8:10]}/{d[5:7]}/{d[0:4]}" if len(d) == 10 else d

dirty = []
for i, r in enumerate(rows):
    r = dict(r)
    k = i % 10
    if k == 0: r["city"] = r["city"].lower()                       # casse
    if k == 1: r["city"] = f'  {r["city"].upper()} '               # casse + espaces
    if k == 2: r["commissioning_date"] = to_dmy(r["commissioning_date"])  # format dd/MM/yyyy
    if k == 3: r["commissioning_date"] = r["commissioning_date"].replace("-", "/")  # yyyy/MM/dd
    if k == 4: r["commissioning_date"] = "2021-13-45"              # date impossible
    if k == 5: r["latitude"] = r["latitude"].replace(".", ",")     # virgule décimale
    if k == 6: r["population"] = "N/A"                             # numérique invalide
    if k == 7: r["population"] = f'{int(r["population"]):,}'.replace(",", " ")  # "2 148 000"
    if k == 8: r["country"] = {v: c for c, v in ISO.items()}[r["country"]]      # "France" au lieu de "FR"
    if k == 9: r["commissioning_date"] = ""                        # date manquante
    dirty.append(r)

# Doublons exacts (≈10 %) et doublons de clé avec une ligne moins complète (≈10 %)
for r in random.sample(rows, max(1, len(rows) // 10)):
    dirty.append(dict(r))
for r in random.sample(rows, max(1, len(rows) // 10)):
    d = dict(r); d["population"] = ""; d["region"] = ""; d["city"] = d["city"].upper()
    dirty.append(d)
random.shuffle(dirty)

buf = io.StringIO()
w = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
w.writeheader(); w.writerows(dirty)
path = f"{LANDING}/stations_csv/stations_cities.csv"
dbutils.fs.put(path, buf.getvalue(), True)
print(f"{len(dirty)} lignes écrites (dont {len(dirty) - len(rows)} doublons) -> {path}")

# COMMAND ----------

display(spark.read.option("header", True).csv(path))
