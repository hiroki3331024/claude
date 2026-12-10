# claude

Databricks と GitHub Actions を使った、データ基盤とデータ分析アプリの個人開発リポジトリです。

## 中身

| フォルダ | 内容 |
|---|---|
| [`japan-stock-databricks/`](japan-stock-databricks/) | J-Quants の日本株データを、Databricks で Bronze → Silver → Gold に加工するパイプライン。Asset Bundles でデプロイする |
| [`.github/workflows/`](.github/workflows/) | CI/CD。プルリクエストでテストと検証、main への merge で本番にデプロイ |

## 今後の予定

決算資料(PDF)も取り込み、株価と決算の両方に答える AI アナリストを作る。
Databricks の Genie、Vector Search、エージェント、Databricks Apps を使う予定です。

| フェーズ | 内容 | 状況 |
|---|---|---|
| 0 | リポジトリ、Asset Bundles、GitHub Actions、J-Quants V2 対応 | 実装済み(Databricks 上での動作は未確認) |
| 1 | 株価・財務の取込(Bronze) | 未着手 |
| 2 | Silver・Gold、データ品質チェック | 未着手 |
| 3 | ダッシュボード、Genie | 未着手 |
| 4 | 決算 PDF の取込・解析、Vector Search | 未着手 |
| 5 | AI エージェント、評価、Databricks Apps で UI 化 | 未着手 |

## はじめ方

セットアップの手順(J-Quants の API キー、Databricks CLI、GitHub Secrets)は
[`japan-stock-databricks/README.md`](japan-stock-databricks/README.md) にあります。

## 開発の流れ

1. ブランチを切って変更し、プルリクエストを作る
2. GitHub Actions が、テストと `databricks bundle validate` を実行する
3. main に merge すると、`databricks bundle deploy -t prod` で本番にデプロイされる

認証情報(API キー、トークン)は GitHub Secrets と Databricks Secrets にだけ置き、コードや文書には書きません。
