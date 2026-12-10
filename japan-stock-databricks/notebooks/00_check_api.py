# Databricks notebook source
# MAGIC %md
# MAGIC # 00 J-Quants API V2 の接続確認
# MAGIC
# MAGIC フェーズ0・1の検証用。次の3点を確かめる。
# MAGIC 1. Free Edition から J-Quants API に通信できるか
# MAGIC 2. APIキー(Secrets: `jquants/api_key`)で認証できるか
# MAGIC 3. V2 の実際の列名(`src/ingestion/jquants_client.py` の `V2_PRICE_COLUMN_MAP` が正しいか)

# COMMAND ----------
import os
import sys

sys.path.insert(0, os.path.abspath(".."))

from src.common.runtime import get_api_key
from src.ingestion.jquants_client import JQuantsClient, V2_BARS_DAILY_PATH, V2_MASTER_PATH

client = JQuantsClient(api_key=get_api_key(dbutils))

# COMMAND ----------
# MAGIC %md ## 銘柄一覧(1銘柄だけ)

# COMMAND ----------
master_raw = client._request(V2_MASTER_PATH, {"code": "7203"})
print("トップレベルのキー:", list(master_raw.keys()))
records = client._extract_records(master_raw)
print("列名:", sorted(records[0].keys()) if records else "レコードなし")
records[:1]

# COMMAND ----------
# MAGIC %md ## 日次株価(列名を変換する前の生レスポンス)

# COMMAND ----------
bars_raw = client._request(V2_BARS_DAILY_PATH, {"code": "7203"})
print("トップレベルのキー:", list(bars_raw.keys()))
bars = client._extract_records(bars_raw)
print("件数:", len(bars))
print("列名:", sorted(bars[0].keys()) if bars else "レコードなし")
if bars:
    print("取得できた期間:", bars[0].get("Date"), "〜", bars[-1].get("Date"))
bars[:2]
