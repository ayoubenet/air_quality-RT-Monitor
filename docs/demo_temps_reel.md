# Démo temps réel : job `AirQuality_Live` + dashboard live

## Pourquoi le dashboard ne bougeait pas

- Le dashboard lisait les tables Gold du workflow **quotidien** (00:00 UTC) : elles changent une fois par jour.
- Sur serverless, un stream ne tourne pas en continu : seul `trigger(availableNow=True)` est accepté.
  Le stream traite ce qui existe puis s'arrête ; sans relance planifiée, rien de nouveau n'arrive.
- OpenAQ publie des valeurs **horaires**, souvent avec 1 à 3 h de retard : relire la même fenêtre
  réécrit les mêmes chiffres.

## Architecture live

```mermaid
flowchart LR
  P[08_live_producer<br/>OpenAQ /latest + Open-Meteo current] -->|JSON toutes les 15 min| V[(raw_landing/live)]
  V -->|Auto Loader availableNow + checkpoint| B[(bronze.live_*)]
  B -->|MERGE dédoublonné| S[(silver.live_measurements)]
  S --> G[gold.v_live_* vues]
  G --> D[Dashboard live, rafraîchi toutes les 15 min]
```

Ce qui change à chaque run (toutes les 15 min) : statut du pipeline (dernier run, nb de runs, lignes),
météo actuelle (Open-Meteo se met à jour toutes les 15 min). Les valeurs de pollution changent
quand les capteurs publient, en général une fois par heure.

## Mise en place (une fois)

1. Pull du dossier Git dans Databricks.
2. Avoir lancé au moins une fois `01` → `02` → `03` (stations, capteurs, dimensions).
3. Jobs & Pipelines → Create job `AirQuality_Live` :
   - tâche `Live_Producer` : notebook `notebooks/08_live_producer`, serverless, 1 retry ;
   - tâche `Live_Processing` : notebook `notebooks/09_live_processing`, dépend de `Live_Producer` ;
   - paramètre de job `catalog` = `tp_decisionnel_dbx_projet_collab` ;
   - Schedule : Advanced → cron `0 0/15 * * * ?`, UTC ; Max concurrent runs = 1 ;
   - notification e-mail en cas d'échec.
   (Équivalent YAML : `resources/live_air_quality.yml`.)
4. **Run now** deux fois à quelques minutes d'intervalle pour amorcer l'historique.

## Dashboard live (nouvelle page ou nouveau dashboard)

| Visuel | Type | Source |
|---|---|---|
| Dernier run, minutes depuis le dernier run, nb de runs, nb de mesures live | Compteurs | `gold.v_live_pipeline_status` |
| PM2.5 maintenant par ville (couleur rouge si > seuil OMS) | Barres | `gold.v_live_city_now` (filtre `pollutant_code = 'pm25'`) |
| Carte des stations colorée par dernière valeur | Carte de points | `gold.v_live_latest` |
| Évolution sur 48 h par ville | Courbes | `gold.v_live_timeline` |
| Météo actuelle par ville | Tableau | `gold.v_live_weather_now` |

Puis **Schedule** du dashboard : toutes les 15 min (ou le plus court que propose le workspace),
décalé de quelques minutes après le job (ex. `5,20,35,50`).

## Déroulé de la démo (3 min)

1. Montrer le job `AirQuality_Live` : historique des runs toutes les 15 min (preuve d'automatisation).
2. Montrer la carte « minutes depuis le dernier run » et le compteur de runs.
3. Cliquer **Run now** sur le job, attendre la fin (≈ 2 min), puis **Refresh** sur le dashboard :
   le compteur de runs augmente, l'heure du dernier run et la météo changent.
4. Montrer dans `09_live_processing` le checkpoint Auto Loader : un run qui ne trouve pas de
   nouveau fichier n'ajoute aucune ligne (idempotence).

Limite à dire franchement : c'est du **micro-batch toutes les 15 min**, au rythme des API ; les capteurs
OpenAQ publient des moyennes horaires, donc la pollution ne peut pas bouger plus vite que la source.
