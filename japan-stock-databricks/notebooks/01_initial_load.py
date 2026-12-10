# Databricks notebook source
# MAGIC %md
# MAGIC # 01 初回ロード: J-Quants API → Bronze → Silver → Gold
# MAGIC
# MAGIC **前提**
# MAGIC - Databricks Secrets: `jquants/api_key` に J-Quants の APIキー(V2)を登録済み
# MAGIC - ジョブのパラメーター: `catalog`、`schema_suffix`(Asset Bundles が渡す)

# COMMAND ----------
# MAGIC %md ## 0. 設定

# COMMAND ----------
import os
import sys

sys.path.insert(0, os.path.abspath(".."))

from datetime import datetime
from src.common.runtime import init_runtime, get_api_key, table_name
from src.common.utils import get_logger, get_date_n_years_ago, get_yesterday
from src.ingestion.jquants_client import JQuantsClient
from src.bronze.load_bronze import BronzeLoader
from src.silver.build_silver import SilverBuilder
from src.quality.data_quality import DataQualityChecker
from src.gold.build_gold import GoldBuilder

logger = get_logger("01_initial_load")

cfg = init_runtime(spark, dbutils)
TARGET_CODES = cfg["jquants"]["target_codes"]
RAW_PATH = cfg["databricks"]["raw_data_path"]

DATE_FROM = get_date_n_years_ago(int(cfg["jquants"]["initial_load_years"]))
DATE_TO   = get_yesterday()

logger.info(f"Initial load: {DATE_FROM} → {DATE_TO}, codes={TARGET_CODES}")

# COMMAND ----------
# MAGIC %md ## 1. J-Quants API クライアント初期化

# COMMAND ----------
client = JQuantsClient(api_key=get_api_key(dbutils))
bronze_loader = BronzeLoader(spark)
ingestion_date = datetime.now().strftime("%Y-%m-%d")

# COMMAND ----------
# MAGIC %md ## 2. 対象銘柄の銘柄情報 → Bronze

# COMMAND ----------
listed_info = []
for code in TARGET_CODES:
    listed_info.extend(client.get_listed_info(code=code))
logger.info(f"  {len(listed_info)} listed_info records fetched")
bronze_loader.load_listed_info(listed_info)

# COMMAND ----------
# MAGIC %md ## 3. 日次株価(銘柄ごと)→ Raw JSON(Volume)→ Bronze
# MAGIC
# MAGIC Free プランは 5 リクエスト/分のため、クライアントが自動で間隔を空ける。

# COMMAND ----------
total_records = 0
failed_codes = []
for code in TARGET_CODES:
    logger.info(f"Fetching prices {code}: {DATE_FROM} → {DATE_TO}")
    try:
        quotes = client.get_prices_daily_quotes(code=code, date_from=DATE_FROM, date_to=DATE_TO)
        if not quotes:
            logger.warning(f"  No data for {code}")
            continue
        raw_file = client.save_raw_json(quotes, "prices", f"{code}_{ingestion_date}", RAW_PATH)
        n = bronze_loader.load_prices_from_json(raw_file, ingestion_date=ingestion_date)
        total_records += n
        logger.info(f"  Merged {n} records → Bronze")
    except Exception as ex:
        failed_codes.append(code)
        logger.error(f"  Failed {code}: {ex}")

logger.info(f"Bronze total records: {total_records}")
if failed_codes:
    raise Exception(f"取得に失敗した銘柄があります: {failed_codes}")

# COMMAND ----------
# MAGIC %md ## 4. Bronze OPTIMIZE

# COMMAND ----------
bronze_loader.optimize_table("daily_quotes", zorder_cols=["Code"])

# COMMAND ----------
# MAGIC %md ## 5. Silver 変換

# COMMAND ----------
silver_builder = SilverBuilder(spark)
n_quotes  = silver_builder.build_daily_quotes(date_from=DATE_FROM, date_to=DATE_TO)
n_listing = silver_builder.build_listed_info()
logger.info(f"Silver: {n_quotes} quotes, {n_listing} listed_info")

# COMMAND ----------
# MAGIC %md ## 6. Data Quality チェック

# COMMAND ----------
dq = DataQualityChecker(spark)
report = dq.check_silver_daily_quotes(date_from=DATE_FROM, date_to=DATE_TO)
print(report.summary())
dq.save_dq_report(report)

if not report.passed:
    raise Exception("DQ checks failed — please review the report above.")

# COMMAND ----------
# MAGIC %md ## 7. Gold 構築

# COMMAND ----------
gold_builder = GoldBuilder(spark)
gold_builder.build_all()

logger.info("=== Initial Load Complete ===")
print(f"""
✅ Initial load finished!
   Period   : {DATE_FROM} → {DATE_TO}
   Records  : {total_records}
   Bronze   : {table_name(cfg, "bronze", "daily_quotes")}
   Silver   : {table_name(cfg, "silver", "daily_quotes")}
   Gold     : {table_name(cfg, "gold", "stock_with_master")}
""")
