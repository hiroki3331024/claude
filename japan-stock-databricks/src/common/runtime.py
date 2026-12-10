"""ノートブック共通の実行時セットアップ

ジョブのパラメーター(catalog、schema_suffix)を環境変数に入れ、
config.yml がそれを読めるようにする。スキーマと Volume もここで作る。
"""
import os
from typing import Optional

from src.common.utils import get_logger, load_config

logger = get_logger(__name__)

SECRET_SCOPE = "jquants"
SECRET_KEY = "api_key"


def _widget(dbutils, name: str, default: str) -> str:
    """ジョブのパラメーター(ノートブックのウィジェット)を読む"""
    try:
        dbutils.widgets.text(name, default)
        value = dbutils.widgets.get(name)
        return value if value is not None else default
    except Exception:
        return default


def init_runtime(spark, dbutils) -> dict:
    """パラメーターを環境変数に反映し、スキーマと Volume を用意して config を返す"""
    os.environ["JSD_CATALOG"] = _widget(dbutils, "catalog", "workspace")
    os.environ["JSD_SCHEMA_SUFFIX"] = _widget(dbutils, "schema_suffix", "")

    cfg = load_config()
    db = cfg["databricks"]
    for schema in (db["schema_bronze"], db["schema_silver"], db["schema_gold"]):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {db['catalog']}.{schema}")
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS "
        f"{db['catalog']}.{db['schema_bronze']}.{db['raw_volume']}"
    )
    logger.info(
        f"catalog={db['catalog']} bronze={db['schema_bronze']} "
        f"silver={db['schema_silver']} gold={db['schema_gold']}"
    )
    return cfg


def get_api_key(dbutils) -> str:
    """Databricks Secrets から APIキーを取る。なければ環境変数を使う"""
    try:
        return dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)
    except Exception:
        key: Optional[str] = os.environ.get("JQUANTS_API_KEY")
        if not key:
            raise RuntimeError(
                f"Secrets({SECRET_SCOPE}/{SECRET_KEY})か環境変数 JQUANTS_API_KEY に"
                "J-Quants の APIキーを登録してください"
            )
        return key


def table_name(cfg: dict, layer: str, table: str) -> str:
    """layer は bronze / silver / gold"""
    db = cfg["databricks"]
    return f"{db['catalog']}.{db['schema_' + layer]}.{table}"
