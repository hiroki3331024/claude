"""Spark なしで動くテスト(J-Quants クライアントと共通関数)"""
import pytest

from src.common.utils import _resolve_env_vars, date_range
from src.ingestion.jquants_client import JQuantsAPIError, JQuantsClient


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    """呼び出しを記録し、用意したレスポンスを順に返す"""

    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def get(self, url, headers=None, params=None, timeout=None):
        self.calls.append({"url": url, "headers": headers, "params": dict(params or {})})
        return self._responses.pop(0)


def make_client(responses):
    session = FakeSession(responses)
    client = JQuantsClient(
        api_key="dummy-key",
        base_url="https://api.example.test/v2",
        min_interval_seconds=0,
        session=session,
    )
    return client, session


# ── JQuantsClient(V2) ─────────────────────────────────────────────────────

class TestJQuantsClient:
    def test_sends_api_key_header_and_v2_path(self):
        client, session = make_client([FakeResponse({"data": []})])
        client.get_prices_daily_quotes(code="7203", date="2024-01-05")
        call = session.calls[0]
        assert call["url"] == "https://api.example.test/v2/equities/bars/daily"
        assert call["headers"] == {"x-api-key": "dummy-key"}
        assert call["params"] == {"code": "7203", "date": "20240105"}

    def test_date_format_normalization(self):
        client, session = make_client([FakeResponse({"data": []})])
        client.get_prices_daily_quotes(code="7203", date_from="2024-01-01", date_to="2024-01-31")
        params = session.calls[0]["params"]
        assert params["from"] == "20240101"
        assert params["to"] == "20240131"

    def test_range_without_code_is_rejected(self):
        client, _ = make_client([])
        with pytest.raises(ValueError):
            client.get_prices_daily_quotes(date_from="2024-01-01", date_to="2024-01-31")

    def test_follows_pagination_key(self):
        client, session = make_client([
            FakeResponse({"data": [{"Code": "7203", "C": 1.0}], "pagination_key": "p2"}),
            FakeResponse({"data": [{"Code": "7203", "C": 2.0}]}),
        ])
        rows = client.get_prices_daily_quotes(code="7203")
        assert [r["Close"] for r in rows] == [1.0, 2.0]
        assert session.calls[1]["params"]["pagination_key"] == "p2"

    def test_normalizes_short_column_names(self):
        rows = JQuantsClient.normalize_price_columns(
            [{"Date": "2024-01-05", "Code": "7203", "O": 1, "H": 2, "L": 0.5, "C": 1.5, "Vo": 10}]
        )
        assert rows[0] == {
            "Date": "2024-01-05", "Code": "7203",
            "Open": 1, "High": 2, "Low": 0.5, "Close": 1.5,
            "Vo": 10,  # 対応表にない列はそのまま通す
        }

    def test_auth_error_is_not_retried(self):
        client, session = make_client([FakeResponse({}, status_code=401)])
        with pytest.raises(JQuantsAPIError):
            client.get_listed_info(code="7203")
        assert len(session.calls) == 1

    def test_missing_api_key_raises(self, monkeypatch):
        monkeypatch.delenv("JQUANTS_API_KEY", raising=False)
        with pytest.raises(ValueError):
            JQuantsClient()


# ── Common Utils ──────────────────────────────────────────────────────────

class TestUtils:
    def test_date_range(self):
        r = date_range("2024-01-01", "2024-01-05")
        assert r == ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]

    def test_date_range_single(self):
        assert date_range("2024-03-15", "2024-03-15") == ["2024-03-15"]

    def test_resolve_env_vars(self, monkeypatch):
        monkeypatch.setenv("TEST_VAR_XYZ", "hello")
        assert _resolve_env_vars("${TEST_VAR_XYZ}") == "hello"
        assert _resolve_env_vars("plain") == "plain"
        assert _resolve_env_vars({"k": "${TEST_VAR_XYZ}"}) == {"k": "hello"}

    def test_resolve_env_vars_default_and_inline(self, monkeypatch):
        monkeypatch.delenv("JSD_UNSET_VAR", raising=False)
        monkeypatch.setenv("JSD_SUFFIX_TEST", "_dev")
        assert _resolve_env_vars("${JSD_UNSET_VAR:-workspace}") == "workspace"
        assert _resolve_env_vars("bronze${JSD_SUFFIX_TEST:-}") == "bronze_dev"
        assert _resolve_env_vars("${JSD_UNSET_VAR}") == "${JSD_UNSET_VAR}"
