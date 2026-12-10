# Databricks notebook source
# MAGIC %md
# MAGIC # 03 パイプライン実行管理
# MAGIC
# MAGIC 初回ロードか増分ロードかを自動で判定し、該当するノートブックを呼び出す。
# MAGIC 日次ジョブ(`resources/daily_pipeline.job.yml`)の入口。

# COMMAND ----------
import os
import sys

sys.path.insert(0, os.path.abspath(".."))

from src.common.runtime import init_runtime, table_name
from src.common.utils import get_logger

logger = get_logger("03_run_pipeline")

cfg = init_runtime(spark, dbutils)
params = {
    "catalog": os.environ["JSD_CATALOG"],
    "schema_suffix": os.environ["JSD_SCHEMA_SUFFIX"],
}

# COMMAND ----------
# MAGIC %md ## Bronze テーブルの存在確認

# COMMAND ----------
def bronze_exists() -> bool:
    try:
        spark.table(table_name(cfg, "bronze", "daily_quotes"))
        return True
    except Exception:
        return False

if bronze_exists():
    logger.info("Bronze table found → Running incremental load")
    target_notebook = "./02_incremental_load"
else:
    logger.info("Bronze table not found → Running initial load")
    target_notebook = "./01_initial_load"

# COMMAND ----------
result = dbutils.notebook.run(target_notebook, 7200, params)
logger.info(f"Pipeline result: {result}")
print(f"Pipeline finished: {result}")
