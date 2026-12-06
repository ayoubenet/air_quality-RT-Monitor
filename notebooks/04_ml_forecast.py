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

# TODO : alias "champion" sur la dernière version, puis scoring → gold.forecast_pm25
# from mlflow import MlflowClient
# MlflowClient().set_registered_model_alias(f"{CATALOG}.gold.pm25_forecaster", "champion", <version>)
