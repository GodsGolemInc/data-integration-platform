# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.0.8] - 2025-11-26

### Added

- テストスイート（BDD形式）
  - `test_raw_storage_bdd.nim`: ストレージ層テスト
  - `test_integration_bdd.nim`: 統合テスト
  - `test_bank_statement_bdd.nim`: 銀行明細アダプターテスト
  - `test_amazon_monthly_bdd.nim`: Amazon月次レポートテスト
  - `test_etl_processor_bdd.nim`: ETLプロセッサーテスト
- デモスクリプト
  - `import_data.nim`: データインポートスクリプト
  - `etl_demo.nim`: ETLデモ
  - `etl_demo_kamishiro.nim`: 神代DBMS連携デモ
  - `etl_demo_with_reconciliation.nim`: 入金消込デモ
  - `dashboard_api_demo.nim`: Dashboard APIデモ
- シェルスクリプト
  - `start.sh`: 起動スクリプト
  - `stop.sh`: 停止スクリプト

## [0.0.7] - 2025-11-26

### Added

- Dashboard API サーバー
  - `src/api/dashboard_api_server.nim`: RESTful API実装
  - 売上トランザクション取得API
  - 入金トランザクション取得API
  - 商品マスタ取得API
  - 売上集計API
  - 期間別サマリーAPI
  - 広告効果分析API
  - 入金消込実行/結果取得API
  - 統計情報API
- 基本サーバー
  - `src/api/server.nim`: 基本APIサーバー

### Changed

- API仕様ドキュメント
  - `DASHBOARD_API_SPECIFICATION.md`: APIエンドポイント仕様

## [0.0.6] - 2025-11-26

### Added

- 入金消込プロセッサー
  - `src/reconciliation/reconciliation_processor.nim`: 神代DBMS連携版
  - `src/reconciliation/reconciliation_processor_standalone.nim`: スタンドアロン版
- マッチングアルゴリズム
  - 1:1 マッチング（1入金→1売上）
  - 1:N マッチング（1入金→複数売上）
  - スコアリングシステム（日付40%、金額60%）
- 消込サマリー生成機能

## [0.0.5] - 2025-11-26

### Added

- CDC (Change Data Capture) イベントパブリッシャー
  - `src/cdc/event_publisher.nim`: イベント配信機能
- イベントタイプ
  - 売上トランザクションイベント
  - 入金トランザクションイベント
  - 商品マスタイベント
  - 入金消込イベント
- バッチイベント配信

## [0.0.4] - 2025-11-26

### Added

- ビジネスモデル定義
  - `src/transform/business_models.nim`: ビジネスエンティティ
  - SalesTransaction（売上トランザクション）
  - DepositTransaction（入金トランザクション）
  - ProductMaster（商品マスタ）
  - ProductSalesAggregate（商品別売上集計）
  - PeriodSalesSummary（期間別サマリー）
  - ReconciliationSummary（消込サマリー）
  - AdvertisingPerformance（広告効果分析）
- ETLプロセッサー
  - `src/transform/etl_processor.nim`: 基本ETL処理
  - `src/transform/etl_processor_kamishiro.nim`: 神代DBMS連携版
- 変換機能
  - 生データ→SalesTransaction変換
  - 生データ→DepositTransaction変換
  - 商品マスタ自動更新
  - 売上集計・分析機能

## [0.0.3] - 2025-11-25

### Added

- データソースアダプター
  - `src/adapters/e_commerce/amazon_seller_central.nim`: Amazon Seller Centralアダプター
  - `src/adapters/e_commerce/amazon_monthly_report.nim`: Amazon月次レポートアダプター
  - `src/adapters/finance/bank_statement.nim`: 銀行明細アダプター
- CSV解析機能
  - Shift_JIS→UTF-8変換
  - 金額フィールド解析
  - 日付フィルタリング
- スキーマ定義（JSON Schema形式）

## [0.0.2] - 2025-11-25

### Added

- ストレージ層
  - `src/storage/raw_storage.nim`: SQLiteベースのRawDataRecord永続化
  - `src/storage/kamishiro_storage.nim`: 神代DBMS統合ストレージ
- RawStorageの機能
  - バッチ保存
  - 重複チェック（チェックサム）
  - クエリ（ソース、ストリーム別）
  - 古いレコード削除
- KamishiroStorageの機能
  - ベクトル変換（売上8次元、入金3次元、商品4次元）
  - メタデータ生成
  - バッチ保存
  - 統計情報取得

## [0.0.1] - 2025-11-25

### Added

- プロジェクト初期設定
  - `data_integration_platform.nimble`: パッケージ設定
  - `.gitignore`: Git除外設定
  - `README.md`: プロジェクト説明
- コアドメイン
  - `src/core/models.nim`: 基本データモデル
    - RawDataRecord（生データレコード）
    - DataSource（データソース定義）
    - ImportResult（インポート結果）
    - QueryOptions（クエリオプション）
  - `src/core/ports.nim`: ポート（インターフェース）定義
    - DataSourceAdapter基底型
    - sourceId, sourceName, availableStreams メソッド
    - fetchRawData, getRawSchema メソッド
  - `src/core/registry.nim`: アダプタレジストリ
- エントリーポイント
  - `src/main.nim`: アプリケーションエントリーポイント

[unreleased]: https://github.com/GodsGolemInc/data-integration-platform/compare/v0.0.8...HEAD
[0.0.8]: https://github.com/GodsGolemInc/data-integration-platform/compare/v0.0.7...v0.0.8
[0.0.7]: https://github.com/GodsGolemInc/data-integration-platform/compare/v0.0.6...v0.0.7
[0.0.6]: https://github.com/GodsGolemInc/data-integration-platform/compare/v0.0.5...v0.0.6
[0.0.5]: https://github.com/GodsGolemInc/data-integration-platform/compare/v0.0.4...v0.0.5
[0.0.4]: https://github.com/GodsGolemInc/data-integration-platform/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/GodsGolemInc/data-integration-platform/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/GodsGolemInc/data-integration-platform/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/GodsGolemInc/data-integration-platform/releases/tag/v0.0.1
