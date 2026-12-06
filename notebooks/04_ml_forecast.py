# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Prévision PM2.5 (bonus) — XGBoost + MLflow
# MAGIC Features temporelles + météo depuis `gold.fact_air_quality`, découpage temporel 80/20,
# MAGIC comparaison au modèle naïf (t-24 h), modèle enregistré dans Unity Catalog.

# COMMAND ----------

# MAGIC %pip install xgboost
# MAGIC %restart_python

# COMMAND ----------

import mlflow, xgboost as xgb
from pyspark.sql import functions as F, Window as W
from sklearn.metrics import mean_absolute_error, root_mean_squared_error
dbutils.widgets.text("catalog", "tp_decisionnel_dbx_projet_collab")
CATALOG = dbutils.widgets.get("catalog")
mlflow.set_registry_uri("databricks-uc")
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/air_quality_forecast")

# COMMAND ----------

w = W.partitionBy("station_key").orderBy("ts")
df = (spark.table(f"{CATALOG}.gold.fact_air_quality").filter("pollutant_key = 1 AND NOT is_value_imputed")
  .withColumn("ts", F.make_timestamp(F.year("date_key"), F.month("date_key"), F.day("date_key"), "hour", F.lit(0), F.lit(0)))
  .withColumn("lag_1", F.lag("value", 1).over(w)).withColumn("lag_3", F.lag("value", 3).over(w))
  .withColumn("lag_24", F.lag("value", 24).over(w))
  .withColumn("roll_24", F.avg("value").over(w.rowsBetween(-24, -1)))
  .withColumn("dow", F.dayofweek("date_key")).dropna()).toPandas().sort_values("ts")
FEATS = ["hour", "dow", "lag_1", "lag_3", "lag_24", "roll_24",
         "temperature_c", "humidity_pct", "wind_speed_kmh", "precipitation_mm"]
cut = int(len(df) * 0.8); train, test = df.iloc[:cut], df.iloc[cut:]

# COMMAND ----------

mlflow.xgboost.autolog(log_models=False)
with mlflow.start_run(run_name="xgb_pm25"):
    model = xgb.XGBRegressor(n_estimators=300, max_depth=6, learning_rate=0.05)
    model.fit(train[FEATS], train["value"])
    pred = model.predict(test[FEATS])
    mlflow.log_metric("mae", mean_absolute_error(test["value"], pred))
    mlflow.log_metric("rmse", root_mean_squared_error(test["value"], pred))
    mlflow.log_metric("mae_naive_24h", mean_absolute_error(test["value"], test["lag_24"]))
    mlflow.xgboost.log_model(model, "model", input_example=train[FEATS].head(5),
        registered_model_name=f"{CATALOG}.gold.pm25_forecaster")
# COMMAND ----------

# Alias "champion" sur la version qui vient d'être enregistrée
from mlflow import MlflowClient
import pandas as pd
MODEL = f"{CATALOG}.gold.pm25_forecaster"
client = MlflowClient()
version = max(int(v.version) for v in client.search_model_versions(f"name='{MODEL}'"))
client.set_registered_model_alias(MODEL, "champion", version)
print(f"{MODEL} v{version} -> champion")

# COMMAND ----------

# Scoring : prévision de l'heure suivante pour chaque station, à partir de son historique
champion = mlflow.xgboost.load_model(f"models:/{MODEL}@champion")
rows = []
for station_key, g in df.groupby("station_key"):
    g = g.sort_values("ts")
    if len(g) < 24:
        continue
    last = g.iloc[-1]
    nxt = last["ts"] + pd.Timedelta(hours=1)
    vals = g["value"].to_numpy()
    rows.append({"station_key": int(station_key), "forecast_for": nxt,
                 "hour": nxt.hour, "dow": nxt.isoweekday() % 7 + 1,   # même convention que dayofweek Spark
                 "lag_1": vals[-1], "lag_3": vals[-3], "lag_24": vals[-24], "roll_24": vals[-24:].mean(),
                 "temperature_c": last["temperature_c"], "humidity_pct": last["humidity_pct"],
                 "wind_speed_kmh": last["wind_speed_kmh"], "precipitation_mm": last["precipitation_mm"]})
scoring = pd.DataFrame(rows)
scoring["predicted_value"] = champion.predict(scoring[FEATS]).astype(float)
scoring["model_version"] = str(version)

(spark.createDataFrame(scoring[["station_key", "forecast_for", "predicted_value", "model_version"]])
   .withColumn("forecast_for", F.col("forecast_for").cast("timestamp"))
   .withColumn("_processed_at", F.current_timestamp())
   .write.mode("append").saveAsTable(f"{CATALOG}.gold.forecast_pm25"))
display(spark.table(f"{CATALOG}.gold.forecast_pm25").orderBy(F.col("_processed_at").desc()))
