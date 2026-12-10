-- ============================================================
-- スキーマ作成
-- ============================================================
-- Databricks Unity Catalog を使用
-- Catalog: workspace (Free Edition の既定カタログ。dev ターゲットではスキーマ名に _dev が付く)

CREATE SCHEMA IF NOT EXISTS workspace.bronze_stocks
COMMENT 'Raw ingestion layer for Japan stock data from J-Quants API';

CREATE SCHEMA IF NOT EXISTS workspace.silver_stocks
COMMENT 'Cleansed and normalized Japan stock data';

CREATE SCHEMA IF NOT EXISTS workspace.gold_stocks
COMMENT 'Aggregated and enriched Japan stock data for analytics and dashboards';

-- ============================================================
-- Bronze テーブル確認クエリ
-- ============================================================
SHOW TABLES IN workspace.bronze_stocks;

-- 最新取り込み日確認
SELECT
  MAX(Date) AS last_loaded_date,
  COUNT(DISTINCT Date) AS loaded_days,
  COUNT(DISTINCT Code) AS stock_count,
  COUNT(*) AS total_records
FROM workspace.bronze_stocks.daily_quotes;

-- ============================================================
-- Silver テーブル確認クエリ
-- ============================================================
SHOW TABLES IN workspace.silver_stocks;

SELECT
  MAX(trade_date) AS last_date,
  COUNT(DISTINCT trade_date) AS trading_days,
  COUNT(DISTINCT code) AS stock_count,
  COUNT(*) AS total_records
FROM workspace.silver_stocks.daily_quotes;

-- DQ ログ確認
SELECT * FROM workspace.silver_stocks.dq_log
ORDER BY checked_at DESC
LIMIT 20;

-- ============================================================
-- Gold テーブル確認クエリ
-- ============================================================
SHOW TABLES IN workspace.gold_stocks;

-- 最新日の主要指標サンプル
SELECT
  trade_date,
  code,
  company_name,
  sector17_name,
  close,
  return_1d,
  return_5d,
  ma5,
  ma25,
  volatility_20d
FROM workspace.gold_stocks.stock_with_master
WHERE trade_date = (SELECT MAX(trade_date) FROM workspace.gold_stocks.stock_with_master)
ORDER BY turnover_value DESC
LIMIT 30;
