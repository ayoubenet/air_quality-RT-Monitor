# Air Quality RT Monitor — Plateforme décisionnelle sur Databricks

Projet collaboratif « Ingénierie de Données et Décisionnel » (ENET'Com, 3ID, 2026-2027).
Architecture médaillon **Bronze / Silver / Gold** 100 % Databricks : ingestion d'API, transformations,
schéma en étoile, orchestration quotidienne avec alerte e-mail, dashboard AI/BI et bonus MLOps.

**Question métier :** quelle est la qualité de l'air (PM2.5, PM10, NO2, O3) par ville et par station,
comment évolue-t-elle dans le temps, et quel est le rôle de la météo (vent, température, pluie) ?

```mermaid
flowchart LR
  A[OpenAQ API v3] --> B[(Bronze)]
  M[Open-Meteo API] --> B
  C[stations_cities.csv] --> B
  B --> S[(Silver)]
  S --> G[(Gold : étoile)]
  G --> D[Dashboard AI/BI]
  G --> ML[Prévision PM2.5 + MLflow]
```

## Sources

| Rôle | Source | Format |
|---|---|---|
| Principale (fait) | [OpenAQ API v3](https://docs.openaq.org/) | JSON, clé API (`X-API-Key`) |
| Complémentaire | [Open-Meteo](https://open-meteo.com/en/docs) | JSON, sans clé |
| Référentiel avec défauts | `stations_cities.csv` | CSV sale (doublons, dates, casse, nombres mal formés) |

## Structure du dépôt

```
├── databricks.yml                    # Databricks Asset Bundle
├── resources/
│   ├── workflow_air_quality.yml      # Job quotidien 00:00 UTC + alerte e-mail
│   └── live_air_quality.yml          # Job temps réel toutes les 15 min
├── notebooks/
│   ├── 00_setup.sql                  # Catalogue, schémas, volume raw_landing
│   ├── 00b_generate_stations_csv.py  # Stations OpenAQ -> CSV avec défauts injectés
│   ├── 01_ingestion_bronze.py        # OpenAQ + Open-Meteo + CSV -> bronze.*
│   ├── 02_transformation_silver.py   # Typage, nettoyage, dédoublonnage, jointure météo
│   ├── 03_aggregation_gold.sql       # Étoile : fact_air_quality + 3 dimensions, PK/FK, clustering
│   ├── 04_ml_forecast.py             # Bonus : XGBoost + MLflow (UC), alias champion, gold.forecast_pm25
│   ├── 05_dashboard_views.sql        # Vues SQL du dashboard
│   ├── 06_drift_monitoring.py        # Bonus : Lakehouse Monitoring
│   ├── 07_quality_checks.sql         # Comptages, dédoublonnage, imputations, FK orphelines
│   ├── 08_live_producer.py           # Temps réel : OpenAQ /latest + météo actuelle -> JSON (15 min)
│   └── 09_live_processing.py         # Auto Loader -> tables et vues live du dashboard
├── data/
│   └── stations_cities_sample.csv    # Exemple de lignes « sales » du référentiel
└── docs/
    ├── plan_projet.md                # Plan de projet détaillé
    └── demo_temps_reel.md            # Job live + dashboard live + déroulé de démo
```

## Modèle Gold

`gold.fact_air_quality` (grain : une mesure horaire d'un polluant dans une station) reliée à
`gold.dim_date`, `gold.dim_station` (ville incluse) et `gold.dim_pollutant` (seuils OMS 2021).
Liquid clustering sur `(date_key, station_key)`, `OPTIMIZE` + `ANALYZE` à chaque run.

## Démarrage

1. **Catalogue** : lancer `notebooks/00_setup.sql` (widget `catalog`, par défaut `tp_decisionnel_dbx_projet_collab`).
2. **Clé OpenAQ** (inscription gratuite sur explore.openaq.org) dans un secret scope :
   ```bash
   databricks secrets create-scope air_quality
   databricks secrets put-secret air_quality openaq_api_key
   ```
3. **CSV** : lancer `notebooks/00b_generate_stations_csv.py`. Il récupère les stations OpenAQ, injecte
   les défauts de qualité (voir `data/stations_cities_sample.csv` et la section 3 du plan) et dépose
   `/Volumes/<catalog>/bronze/raw_landing/stations_csv/stations_cities.csv`.
4. **Premier chargement** : lancer `01` → `02` → `03` → `05` à la main avec `days_back = 30`,
   puis `07` pour vérifier la qualité (et prendre les captures).
5. **Workflow** : soit créer le job dans l'interface (voir le plan, section 7), soit déployer le bundle :
   ```bash
   databricks bundle validate
   databricks bundle deploy -t dev --var="alert_email=vous@exemple.com"
   ```
6. **Dashboard** : Dashboards → Create dashboard sur le SQL Warehouse, à partir des vues `gold.*`.

7. **Temps réel** : job `AirQuality_Live` toutes les 15 min, voir [`docs/demo_temps_reel.md`](docs/demo_temps_reel.md).

Tous les notebooks lisent le catalogue depuis le paramètre `catalog` : un seul endroit à changer.

## Documentation

Le plan complet (architecture, règles Silver, modèle Gold, workflow, dashboard, captures à prendre,
planning et plan du rapport) est dans [`docs/plan_projet.md`](docs/plan_projet.md).
