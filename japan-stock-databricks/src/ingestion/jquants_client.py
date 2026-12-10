"""J-Quants API V2 クライアント

V1(メールアドレス・パスワードでトークンを取る方式)は廃止され、
V2 では APIキーを x-api-key ヘッダーに付けて呼ぶ。

確認済み(JPX 公式の V1→V2 移行ガイドより):
- ベース URL: https://api.jquants.com/v2
- 認証: x-api-key ヘッダー
- 株価: /v1/prices/daily_quotes → /v2/equities/bars/daily
- 銘柄一覧: /v1/listed/info → /v2/equities/master
- 一部の列名が短縮された(例: Open → O、Close → C)
- Free プランは 5 リクエスト/分

未確認(フェーズ1で notebooks/00_check_api.py を使い、実レスポンスで確認する):
- 財務情報のパス(V2_STATEMENTS_PATH)
- レコードが入っている JSON のキー名(どのキーでも取れるよう、最初のリスト値を使う)
- O・C 以外の列名の対応(V2_PRICE_COLUMN_MAP)
"""
import json
import os
import time
from typing import Optional

import requests

from src.common.utils import get_logger, load_config, retry

logger = get_logger(__name__)

V2_BARS_DAILY_PATH = "/equities/bars/daily"
V2_MASTER_PATH = "/equities/master"
# 要確認: V2 での財務情報のパス
V2_STATEMENTS_PATH = "/fins/summary"

# V2 の短縮列名 → Bronze が使う V1 の列名。
# O と C は公式ガイドで確認済み。H・L は同じ規則と仮定した未確認の対応。
# ここにない列は名前を変えずに通す。
V2_PRICE_COLUMN_MAP = {
    "O": "Open",
    "H": "High",
    "L": "Low",
    "C": "Close",
}


class JQuantsAPIError(RuntimeError):
    """J-Quants API がエラーを返したとき"""


class JQuantsClient:
    """J-Quants API V2 クライアント

    - APIキーは引数、config の jquants.api_key、環境変数 JQUANTS_API_KEY の順で探す
    - Free プランのレート制限(5 リクエスト/分)に合わせ、呼び出し間隔を空ける
    - pagination_key が返る場合は、最後のページまで続けて取得する
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        min_interval_seconds: Optional[float] = None,
        session: Optional[requests.Session] = None,
    ):
        cfg = load_config()["jquants"]
        key = api_key or cfg.get("api_key") or os.environ.get("JQUANTS_API_KEY")
        if not key or key.startswith("${"):
            raise ValueError(
                "J-Quants の APIキーがありません。Databricks Secrets(jquants/api_key)"
                "か環境変数 JQUANTS_API_KEY に設定してください。"
            )
        self._api_key = key
        self.base_url = (base_url or cfg["base_url"]).rstrip("/")
        self.min_interval = (
            min_interval_seconds
            if min_interval_seconds is not None
            else float(cfg.get("min_request_interval_seconds", 12.5))
        )
        self._session = session or requests.Session()
        self._last_request_at = 0.0

    # ── HTTP ───────────────────────────────────────────────────────────────

    def _throttle(self) -> None:
        wait = self.min_interval - (time.monotonic() - self._last_request_at)
        if wait > 0:
            time.sleep(wait)
        self._last_request_at = time.monotonic()

    @retry(max_attempts=3, wait_seconds=15, exceptions=(requests.RequestException,))
    def _request(self, path: str, params: dict) -> dict:
        self._throttle()
        resp = self._session.get(
            f"{self.base_url}{path}",
            headers={"x-api-key": self._api_key},
            params=params,
            timeout=60,
        )
        if resp.status_code in (401, 403):
            # キーの誤りや権限不足はリトライしても直らない
            raise JQuantsAPIError(
                f"{resp.status_code}: APIキーかプランの権限を確認してください ({path})"
            )
        resp.raise_for_status()
        return resp.json()

    @staticmethod
    def _extract_records(payload: dict) -> list[dict]:
        """レスポンスからレコードの配列を取り出す(キー名に依存しない)"""
        for key, value in payload.items():
            if key != "pagination_key" and isinstance(value, list):
                return value
        return []

    def _get_all(self, path: str, params: Optional[dict] = None) -> list[dict]:
        params = dict(params or {})
        records: list[dict] = []
        while True:
            payload = self._request(path, params)
            records.extend(self._extract_records(payload))
            next_key = payload.get("pagination_key")
            if not next_key:
                return records
            params["pagination_key"] = next_key

    # ── エンドポイント ─────────────────────────────────────────────────────

    @staticmethod
    def _date_params(
        date: Optional[str], date_from: Optional[str], date_to: Optional[str]
    ) -> dict:
        params = {}
        if date:
            params["date"] = date.replace("-", "")
        if date_from:
            params["from"] = date_from.replace("-", "")
        if date_to:
            params["to"] = date_to.replace("-", "")
        return params

    @staticmethod
    def normalize_price_columns(records: list[dict]) -> list[dict]:
        """V2 の短縮列名を Bronze のスキーマ(V1 の列名)にそろえる"""
        return [
            {V2_PRICE_COLUMN_MAP.get(k, k): v for k, v in r.items()} for r in records
        ]

    def get_listed_info(self, code: Optional[str] = None) -> list[dict]:
        """上場銘柄一覧を取得"""
        params = {"code": code} if code else {}
        return self._get_all(V2_MASTER_PATH, params)

    def get_prices_daily_quotes(
        self,
        code: Optional[str] = None,
        date: Optional[str] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
    ) -> list[dict]:
        """日次株価を取得し、列名を Bronze のスキーマにそろえて返す

        期間(from/to)で取るときは銘柄コードを指定する。
        """
        if (date_from or date_to) and not code:
            raise ValueError("期間を指定するときは銘柄コード(code)も指定してください")
        params = self._date_params(date, date_from, date_to)
        if code:
            params["code"] = code
        return self.normalize_price_columns(self._get_all(V2_BARS_DAILY_PATH, params))

    def get_statements(
        self, code: Optional[str] = None, date: Optional[str] = None
    ) -> list[dict]:
        """財務情報を取得(パスは要確認)"""
        params = self._date_params(date, None, None)
        if code:
            params["code"] = code
        return self._get_all(V2_STATEMENTS_PATH, params)

    # ── Raw 保存 ───────────────────────────────────────────────────────────

    @staticmethod
    def save_raw_json(
        data: list[dict], category: str, partition_key: str, base_path: str
    ) -> str:
        """取得データを Raw JSON として保存(Unity Catalog の Volume を想定)"""
        path = os.path.join(base_path, category, f"{partition_key}.json")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        logger.info(f"Saved raw JSON: {path} ({len(data)} records)")
        return path
