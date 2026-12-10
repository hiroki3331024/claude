# Japan Stock Databricks Pipeline

J-Quants API から日本株データを取得し、Databricks Free Edition 上で  
Bronze → Silver → Gold の Medallion Architecture で管理・分析するデータ基盤です。

---

## アーキテクチャ

```
J-Quants API V2(APIキー認証)
    │
    ▼
[Ingestion] jquants_client.py
    │  (Raw JSON を Unity Catalog の Volume に保存)
    ▼
[Bronze] Delta Table ─ 生データをそのまま格納 (MERGE upsert)
    │
    ▼
[Silver] Delta Table ─ クレンジング・型変換・正規化 (MERGE upsert)
    │           │
    │         [DQ Check] Data Quality ログ記録
    ▼
[Gold]  Delta Table ─ テクニカル指標・集計・銘柄マスタ結合
    │
    ├── Databricks SQL Dashboard  (騰落率・セクター別・チャート)
    └── Databricks Genie          (自然言語でデータ探索)
```

## ディレクトリ構成

```
japan-stock-databricks/
├── databricks.yml              # Asset Bundles(dev / prod ターゲット)
├── resources/
│   └── daily_pipeline.job.yml  # 日次ジョブ(サーバーレス)
├── src/
│   ├── ingestion/jquants_client.py  # J-Quants API V2 クライアント
│   ├── bronze/ silver/ gold/        # 各層の処理
│   ├── quality/data_quality.py      # DQ チェック
│   └── common/                      # 設定読込・実行時セットアップ
├── notebooks/
│   ├── 00_check_api.py         # API 接続と V2 の列名の確認
│   ├── 01_initial_load.py      # 初回ロード
│   ├── 02_incremental_load.py  # 日次増分ロード
│   └── 03_run_pipeline.py      # 初回/増分を判定して実行(ジョブの入口)
├── sql/                        # スキーマ作成・検証・ダッシュボード用クエリ
├── config/config.yml           # パラメーター(対象銘柄など)
└── tests/                      # pytest(Spark なし / Spark あり)
```

CI/CD はリポジトリ直下の `.github/workflows/japan-stock-ci.yml`(プルリクエスト時)と
`japan-stock-cd.yml`(main への merge 時)にある。

## 使用技術

| カテゴリ | 技術 |
|---|---|
| データソース | J-Quants API V2 (無料プラン) |
| 処理エンジン | Apache Spark (Databricks) |
| ストレージ形式 | Delta Lake |
| メタデータ管理 | Unity Catalog |
| ワークフロー | Lakeflow Jobs(サーバーレス)+ Asset Bundles |
| CI/CD | GitHub Actions |
| 可視化 | Databricks SQL Dashboard |
| AI 探索 | Databricks Genie |
| テスト | pytest + PySpark |

## セットアップ

### 1. J-Quants
1. J-Quants にログインし、ダッシュボードの「設定 » APIキー」で APIキーを発行する
   (V2 ではメールアドレス・パスワードでのトークン取得は使わない)

### 2. Databricks(Free Edition)
1. [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) を入れ、`databricks auth login` でワークスペースにログインする
2. APIキーを Secrets に登録する
   ```bash
   databricks secrets create-scope jquants
   databricks secrets put-secret jquants api_key
   ```
3. dev にデプロイして、接続を確認する
   ```bash
   databricks bundle deploy
   ```
   ワークスペースで `notebooks/00_check_api.py` を開いて実行し、通信・認証・V2 の列名を確かめる
4. 日次ジョブを手動で実行する
   ```bash
   databricks bundle run daily_pipeline
   ```

### 3. GitHub Actions(CI/CD)
リポジトリの Settings → Secrets and variables → Actions に次を登録する。

| 名前 | 値 |
|---|---|
| `DATABRICKS_HOST` | ワークスペースの URL(`https://....cloud.databricks.com`) |
| `DATABRICKS_TOKEN` | Databricks の個人アクセストークン |

- プルリクエスト: pytest と `databricks bundle validate`
- main への merge: pytest の後、`databricks bundle deploy -t prod`

Secrets が未登録の間は、検証とデプロイの手順だけがスキップされる。

### ローカルテスト
```bash
pip install -r requirements-dev.txt
python -m pytest -v
```
Spark を使うテストは pyspark がない環境では自動でスキップされる。

### 環境の分け方
| ターゲット | スキーマ | スケジュール |
|---|---|---|
| dev(既定) | `bronze_stocks_dev` など(末尾に `_dev`) | 一時停止 |
| prod | `bronze_stocks` など | 平日 7:00(日本時間) |

`docs/setup_and_execution_guide.html` は V1 API・Repos 前提の旧手順書。

## テーブル一覧

| レイヤー | テーブル | 説明 |
|---|---|---|
| Bronze | `workspace.bronze_stocks.daily_quotes` | 日次株価 (Raw) |
| Bronze | `workspace.bronze_stocks.listed_info` | 上場銘柄情報 (Raw) |
| Silver | `workspace.silver_stocks.daily_quotes` | クレンジング済み株価 |
| Silver | `workspace.silver_stocks.listed_info` | クレンジング済み銘柄情報 |
| Silver | `workspace.silver_stocks.dq_log` | DQ チェック結果ログ |
| Gold | `workspace.gold_stocks.stock_metrics` | テクニカル指標付き株価 |
| Gold | `workspace.gold_stocks.stock_with_master` | 銘柄マスタ結合済み |
| Gold | `workspace.gold_stocks.sector_summary` | セクター別日次集計 |

## 計算される指標

- **移動平均**: MA5, MA25, MA75
- **リターン**: 1日・5日・21日
- **ボラティリティ**: 20日標準偏差
- **出来高移動平均**: 5日
- **52週高値・安値**: 乖離率
