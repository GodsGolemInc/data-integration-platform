# Data Integration Platform

販売管理ダッシュボード向けのデータ統合プラットフォーム。ヘキサゴナルアーキテクチャに基づき、複数データソースからのETL処理と入金消込機能を提供します。

## 概要

Data Integration Platformは、ECサイト（Amazon）と銀行明細データを統合し、ビジネスインサイトを生成するためのETLシステムです。

### 主要機能

- **データ取込アダプター**: Amazon Seller Central、銀行明細CSV対応
- **Raw Storage**: SQLite/神代DBMS連携によるデータ永続化
- **ETL変換**: 生データからビジネスモデルへの変換
- **入金消込**: 売上と入金のマッチング処理
- **CDC (Change Data Capture)**: データ変更イベントのストリーミング配信
- **Dashboard API**: RESTful APIによるデータ提供

## アーキテクチャ

```
src/
├── core/                    # コアドメイン
│   ├── models.nim          # データモデル定義
│   ├── ports.nim           # ポート（インターフェース）
│   └── registry.nim        # アダプタレジストリ
├── adapters/               # 外部データソースアダプター
│   ├── e_commerce/         # ECサイト
│   │   ├── amazon_seller_central.nim
│   │   └── amazon_monthly_report.nim
│   └── finance/            # 金融
│       └── bank_statement.nim
├── storage/                # ストレージ層
│   ├── raw_storage.nim     # SQLiteストレージ
│   └── kamishiro_storage.nim # 神代DBMS連携
├── transform/              # 変換層
│   ├── business_models.nim # ビジネスモデル
│   ├── etl_processor.nim   # ETLプロセッサー
│   └── etl_processor_kamishiro.nim
├── cdc/                    # Change Data Capture
│   └── event_publisher.nim # イベントパブリッシャー
├── reconciliation/         # 入金消込
│   ├── reconciliation_processor.nim
│   └── reconciliation_processor_standalone.nim
├── api/                    # API層
│   ├── server.nim          # 基本サーバー
│   └── dashboard_api_server.nim # Dashboard API
└── main.nim                # エントリーポイント
```

## 必要環境

- Nim >= 2.0.0
- 依存パッケージ:
  - jester >= 0.6.0
  - tiny_sqlite

## インストール

```bash
# 依存パッケージのインストール
nimble install

# ビルド
nimble build
```

## 使用方法

### データインポート

```bash
nim c -r scripts/import_data.nim
```

### ETLデモ実行

```bash
nim c -r scripts/etl_demo.nim
```

### Dashboard APIサーバー起動

```bash
nim c -r scripts/dashboard_api_demo.nim
```

APIは `http://localhost:8080/api/v1` で利用可能です。

### テスト実行

```bash
# ETLプロセッサーテスト
nim c -r tests/test_etl_processor_bdd.nim

# 銀行明細アダプターテスト
nim c -r tests/test_bank_statement_bdd.nim

# Amazon月次レポートテスト
nim c -r tests/test_amazon_monthly_bdd.nim
```

## API エンドポイント

| メソッド | パス | 説明 |
|----------|------|------|
| GET | /health | ヘルスチェック |
| GET | /api/v1/sales/transactions | 売上トランザクション取得 |
| GET | /api/v1/deposits/transactions | 入金トランザクション取得 |
| GET | /api/v1/products/masters | 商品マスタ取得 |
| GET | /api/v1/sales/aggregates | 売上集計データ取得 |
| GET | /api/v1/sales/summary | 期間別サマリー取得 |
| GET | /api/v1/advertising/performance | 広告効果分析 |
| POST | /api/v1/reconciliation/execute | 入金消込実行 |
| GET | /api/v1/reconciliation/results | 消込結果取得 |
| GET | /api/v1/statistics/overview | 統計情報取得 |

## ビジネスモデル

### SalesTransaction（売上トランザクション）
- 注文番号、SKU、商品名、販売日時
- 単価、数量、売上総額
- 手数料（販売手数料、FBA手数料、その他）
- 純利益

### DepositTransaction（入金トランザクション）
- 入金日、入金額、入金元
- 銀行名、支店名、口座番号
- 消込状態、紐付け売上ID

### ProductMaster（商品マスタ）
- SKU、ASIN、商品名、カテゴリー
- 価格、累計販売数、累計売上額

## ライセンス

MIT License

## 作者

GodsGolemInc
