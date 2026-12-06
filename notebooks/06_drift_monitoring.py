# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Surveillance de dérive (bonus) — Lakehouse Monitoring
# MAGIC Remplace Evidently. Peut être absent de la Free Edition : dans ce cas, le signaler dans le rapport.

# COMMAND ----------

dbutils.widgets.text("catalog", "tp_decisionnel_dbx_projet_collab")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import MonitorTimeSeries
w = WorkspaceClient()
w.quality_monitors.create(
    table_name=f"{CATALOG}.silver.air_quality_enriched",
    assets_dir=f"/Workspace/Users/{w.current_user.me().user_name}/monitoring",
    output_schema_name=f"{CATALOG}.gold",
    time_series=MonitorTimeSeries(timestamp_col="measured_at", granularities=["1 day"]))