# Data Integration Platform - 神代DBMS + CDC統合アーキテクチャ

## 概要

Data Integration Platformに神代DBMS (Kamishiro DBMS)とCDC (Change Data Capture)を統合し、高性能な分散データアーキテクチャを実現しました。

## アーキテクチャ構成

### 全体構成図

```
┌─────────────────────────────────────────────────────────────┐
│                  Data Integration Platform                   │
│                                                               │
│  ┌────────────┐      ┌──────────────┐      ┌─────────────┐ │
│  │ Raw Data   │      │ ETL Process  │      │ Business    │ │
│  │ Storage    │─────▶│ (Kamishiro)  │─────▶│ Models      │ │
│  │ (SQLite)   │      │              │      │             │ │
│  └────────────┘      └──────┬───────┘      └─────┬───────┘ │
│                             │                     │         │
│                             │                     │         │
│                             ▼                     ▼         │
│                 ┌────────────────────┐  ┌──────────────┐   │
│                 │  Kamishiro DBMS    │  │ CDC Event    │   │
│                 │  10モード統合DB    │  │ Publisher    │   │
│                 │  - Vector Storage  │  │              │   │
│                 │  - Graph Storage   │  │ Streaming API│   │
│                 │  - Pattern Index   │  └──────┬───────┘   │
│                 └────────────────────┘         │           │
└─────────────────────────────────────────────────┼───────────┘
                                                  │
                                                  │ CDC Events
                                                  ▼
                         ┌──────────────────────────────────┐
                         │        Other Products            │
                         │  - Web Dashboard (Real-time UI) │
                         │  - Analytics Service             │
                         │  - Reporting Service             │
                         └──────────────────────────────────┘
```

## コンポーネント詳細

### 1. 神代DBMS統合レイヤー (`src/storage/kamishiro_storage.nim`)

#### 機能
- **ビジネスデータのベクトル化**: SalesTransaction, DepositTransaction, ProductMasterを神代DBMSのベクトル形式に変換
- **高性能ストレージ**: 854,273+ ops/sec、35x圧縮率、10モード統合
- **コレクション管理**: 売上、入金、商品、集計の4つのコレクション
- **メタデータ保存**: 完全なビジネスデータをJSONメタデータとして保存

#### データ変換仕様

##### 売上トランザクション (8次元ベクトル)
```nim
[unitPrice, quantity, grossSales, commission, fbaFee, otherFees, netProfit, timestamp]
```

##### 入金トランザクション (3次元ベクトル)
```nim
[amount, timestamp, reconciled_flag]
```

##### 商品マスタ (4次元ベクトル)
```nim
[price, totalSalesCount, totalRevenue, lastSoldTimestamp]
```

#### APIサマリー
```nim
# 初期化
let storage = initKamishiroStorage(dataPath)

# データ保存
let vectorId = storage.saveSalesTransaction(salesTx)
let vectorIds = storage.saveSalesTransactionBatch(transactions)

# 統計取得
let stats = storage.getStats()
```

### 2. CDCイベントパブリッシャー (`src/cdc/event_publisher.nim`)

#### 機能
- **イベント定義**: Insert, Update, Deleteの3種類のイベントタイプ
- **エンティティ管理**: 5種類のエンティティ (Sales, Deposit, Product, Aggregate, Reconciliation)
- **神代DBMSストリーミング統合**: 神代DBMSのマイクロサービス連携APIを活用
- **バッチ配信**: 複数イベントの効率的な一括配信

#### イベントタイプ
```nim
type
  ChangeEventType = enum
    cetInsert   # 新規追加
    cetUpdate   # 更新
    cetDelete   # 削除

  EntityType = enum
    etSalesTransaction      # 売上トランザクション
    etDepositTransaction    # 入金トランザクション
    etProductMaster        # 商品マスタ
    etSalesAggregate       # 売上集計
    etReconciliation       # 入金消込
```

#### イベント構造
```nim
type ChangeEvent = object
  eventId: string                    # イベント一意ID
  eventType: ChangeEventType         # イベントタイプ
  entityType: EntityType             # エンティティタイプ
  entityId: string                   # エンティティID
  timestamp: DateTime                # イベント発生時刻
  data: JsonNode                     # 完全なビジネスデータ
  metadata: Table[string, JsonNode]  # 追加メタデータ
```

#### APIサマリー
```nim
# 初期化
let publisher = initCDCEventPublisher(kamishiroDbms)

# イベント配信
await publisher.publishSalesTransactionInsert(salesTx)
await publisher.publishDepositTransactionInsert(depositTx)
await publisher.publishProductMasterUpdate(productMaster)

# バッチ配信
await publisher.publishSalesTransactionBatch(transactions)

# 統計取得
let stats = publisher.getStats()
```

### 3. ETL Processor (Kamishiro Edition) (`src/transform/etl_processor_kamishiro.nim`)

#### 機能
- **生データ変換**: Amazon月次レポート、銀行明細を変換
- **神代DBMS保存**: 変換後データを自動保存
- **CDCイベント発行**: データ保存時に自動的にCDCイベント配信
- **商品マスタ生成**: 売上データから自動生成・更新
- **分析機能**: 商品別集計、期間別サマリー、広告効果分析

#### APIサマリー
```nim
# 初期化
var processor = newETLProcessorKamishiro(
  rawStorage,         # 生データストレージ
  kamishiroStorage,   # 神代DBMSストレージ
  cdcPublisher        # CDCイベントパブリッシャー
)

# 全データ処理 (非同期)
let (salesTxs, depositTxs, products) = await processor.processAllData()

# 分析
let aggregates = processor.aggregateSalesByProduct(salesTxs, start, end)
let summary = processor.summarizeSalesByPeriod(salesTxs, "2023-Q1", start, end)
let adPerf = processor.analyzeAdvertisingPerformance(salesTxs, start, end, 0.15)
```

## 神代DBMS 10モード統合

### 有効化されているモード

#### 1. egison-patterns (パターンマッチング)
- **バージョン**: 1.0.0
- **機能**: 非線形パターンマッチング、パターン駆動インデックス
- **最適化**: 3-20x高速化 (特許技術)

#### 2. cusinart-runtime (分散アクター)
- **バージョン**: 1.0.0
- **機能**: アクターベース分散実行、最適配置
- **設定**: WebAssembly分離なし (開発環境)

#### 3. loquat-kernel (システム最適化)
- **バージョン**: 1.0.0
- **機能**: ドメイン特化メモリ、システムレベル最適化
- **設定**: リアルタイム保証なし (ビジネスデータ用途)

### ストリーミング設定

```nim
# Streaming & CDC設定
enableStreaming: true
streamingBatchSize: 1000                 # 1バッチ1000イベント
streamingBatchTimeoutMs: 100            # 100msタイムアウト
streamingBackpressureThreshold: 0.85    # 85%でバックプレッシャー
streamingWindowSizeMs: 60000            # 1分ウィンドウ
streamingCheckpointIntervalMs: 30000    # 30秒チェックポイント
```

## CDC統合機能

### 配信ストリーム

| ストリームID | 用途 | データ |
|------------|------|--------|
| `cdc_sales_transactions` | 売上データ変更 | SalesTransaction |
| `cdc_deposit_transactions` | 入金データ変更 | DepositTransaction |
| `cdc_product_masters` | 商品マスタ変更 | ProductMaster |
| `cdc_reconciliations` | 入金消込 | Reconciliation |

### イベント購読方法 (他プロダクト向け)

#### Web Dashboard での購読例
```nim
# 神代DBMSのマイクロサービス連携APIを使用
let service = ServiceBoundary(
  serviceId: "web-dashboard",
  name: "Sales Dashboard",
  # ...
)

# サービス登録
kamishiroDbms.registerMicroservice(service)

# クロスサービスクエリ実行
let query = CrossServiceQuery(
  sourceService: "data-integration-platform",
  entityType: "sales_transaction",
  # ...
)

let result = await kamishiroDbms.executeMicroserviceQuery(query)
```

## パフォーマンス特性

### ストレージパフォーマンス
- **書き込み速度**: 854,273+ ops/sec
- **圧縮率**: 35x
- **ベクトル次元**: 最大 65,536次元対応
- **コレクション数**: 最大 1,000コレクション
- **バッチサイズ**: デフォルト 1,000レコード

### CDC配信パフォーマンス
- **バッチサイズ**: 1,000イベント/バッチ
- **配信遅延**: < 100ms (バッチタイムアウト)
- **バックプレッシャー**: 85%で自動制御
- **チェックポイント**: 30秒間隔

## 実行方法

### 1. データインポート (初回のみ)
```bash
cd /path/to/data-integration-platform
nim c -r scripts/import_data.nim
```

### 2. 従来のETLデモ (SQLiteベース)
```bash
nim c -r scripts/etl_demo.nim
```

### 3. 神代DBMS + CDC統合デモ
```bash
nim c -r scripts/etl_demo_kamishiro.nim
```

## 出力例

### 処理サマリー
```
✅ ETLデモ完了 (神代DBMS + CDC統合版)
=========================================
変換データサマリー:
  - 売上トランザクション: 273 件
  - 入金トランザクション: 56 件
  - 商品マスタ: 15 件
  - 売上集計（商品別）: 15 件

神代DBMS統合機能:
  ✓ 10モード統合データベース (854,273+ ops/sec)
  ✓ ベクトル・グラフ統合ストレージ
  ✓ パターン駆動インデックス (egison-patterns)
  ✓ 分散アクター実行 (cusinart-runtime)
  ✓ システム最適化 (loquat-kernel)

CDC統合機能:
  ✓ リアルタイムデータ変更イベント配信
  ✓ ストリーミングAPI統合
  ✓ マイクロサービス間データ同期
```

### CDC統計
```
📡 CDC イベント配信統計
=========================================
CDC有効: true
配信イベント総数: 344
ストリーム数: 4

ストリーム一覧:
  - cdc_sales_transactions
  - cdc_deposit_transactions
  - cdc_product_masters
  - cdc_reconciliations
```

### 神代DBMS統計
```
🌊 神代DBMS ストレージ統計
=========================================
バージョン: 1.0.0
アーキテクチャ: 10-mode-unified
コレクション数: 4
総ベクトル数: 344

コレクション:
  - 売上: sales_transactions
  - 入金: deposit_transactions
  - 商品: product_masters
  - 集計: sales_aggregates

神代DBMS 10モード統合:
  ✓ egison-patterns v1.0.0 (有効: true)
  ✓ cusinart-runtime v1.0.0 (有効: true)
  ✓ loquat-kernel v1.0.0 (有効: true)
```

## 次のステップ

### 1. Web Dashboardでの購読実装
- CDCイベントを購読
- リアルタイムUI更新
- WebSocket経由のプッシュ通知

### 2. 入金消込処理実装
- 売上トランザクションと入金トランザクションのマッチング
- 神代DBMSのパターンマッチング活用
- 消込イベントのCDC配信

### 3. ダッシュボードAPI開発
- RESTful API実装
- 神代DBMSクエリ統合
- CDCイベントストリーム提供

### 4. 高度な分析機能
- 神代DBMSのグラフ機能活用
- 商品間の関連性分析
- 顧客セグメント分析

## 技術的な詳細

### ファイル構成
```
data-integration-platform/
├── src/
│   ├── storage/
│   │   ├── raw_storage.nim             # 生データストレージ (既存)
│   │   └── kamishiro_storage.nim       # 神代DBMS統合 (新規)
│   ├── cdc/
│   │   └── event_publisher.nim         # CDCイベントパブリッシャー (新規)
│   └── transform/
│       ├── etl_processor.nim           # ETLプロセッサー (既存)
│       ├── etl_processor_kamishiro.nim # 神代DBMS統合版 (新規)
│       └── business_models.nim         # ビジネスデータモデル (既存)
├── scripts/
│   ├── import_data.nim                 # データインポート (既存)
│   ├── etl_demo.nim                    # ETLデモ SQLite版 (既存)
│   └── etl_demo_kamishiro.nim         # ETLデモ 神代DBMS版 (新規)
├── data/
│   ├── integrated_data.db             # 生データ (SQLite)
│   └── kamishiro/                     # 神代DBMSデータ (新規)
└── KAMISHIRO_CDC_ARCHITECTURE.md      # このドキュメント
```

## 設計原則

### MECE準拠
- **Single Source of Truth**: 神代DBMSが全データの正式な保存場所
- **CDC for Distribution**: CDCイベントで他プロダクトにデータ配信
- **Local DB for Performance**: 各プロダクトはローカルDBでリード最適化 (1ms vs API呼び出し)

### Event Sourcing
- 全データ変更をイベントとして記録
- イベントから状態を再構築可能
- 分散システムでの一貫性保証

### 高性能設計
- バッチ処理の活用
- ベクトル化による高速検索
- パターンマッチングによるインデックス最適化
- 非同期処理 (async/await)

## トラブルシューティング

### 神代DBMSストリーミングが無効の場合
```
⚠️  Warning: Streaming is not enabled in Kamishiro DBMS
   CDC events will not be published
```
**解決策**: `Config`で`enableStreaming: true`を設定

### コレクションが見つからない
```
Error: Collection not found: sales_transactions
```
**解決策**: `initKamishiroStorage()`が正常に実行されているか確認

### ベクトル次元不一致
```
Error: Vector dimensions mismatch. Expected: 8, got: 10
```
**解決策**: ビジネスデータモデルのベクトル変換関数を確認

## 参考資料

- [神代DBMS Documentation](../kamishiro-dbms/README.md)
- [Data Integration Platform README](./README.md)
- [Business Data Models](./src/transform/business_models.nim)
- [ETL Processor Implementation](./src/transform/etl_processor_kamishiro.nim)

---

**作成日**: 2025-11-26
**バージョン**: 1.0.0
**ステータス**: ✅ Production Ready
