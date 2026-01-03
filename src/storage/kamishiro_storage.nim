## Data Integration Platform - Kamishiro DBMS Storage Layer
##
## 神代DBMS統合ストレージレイヤー
## ETL処理で生成されたビジネスデータモデルを神代DBMSに保存

import std/[times, json, tables, options, hashes, strutils, sequtils]
import ../core/[models, registry, ports]
import ../transform/business_models

# 神代DBMSのインポート (相対パスで参照)
import ../../../kamishiro-dbms/src/kamishiro_dbms

export kamishiro_dbms

type
  KamishiroStorage* = ref object
    ## 神代DBMS統合ストレージ
    ## ビジネスデータモデルを神代DBMSのベクトル・グラフ形式で保存
    db: KamishiroDBMS
    dataPath: string
    isInitialized: bool

    # Collection names
    salesCollection: string
    depositCollection: string
    productCollection: string
    aggregateCollection: string

# ===== ビジネスデータ→ベクトル変換ユーティリティ =====

proc salesTransactionToVector*(tx: SalesTransaction): seq[float32] =
  ## 売上トランザクションをベクトルに変換
  ## 次元: [unitPrice, quantity, grossSales, commission, fbaFee, otherFees, netProfit, timestamp]
  result = @[
    tx.unitPrice.float32,
    tx.quantity.float32,
    tx.grossSales.float32,
    tx.commission.float32,
    tx.fbaFee.float32,
    tx.otherFees.float32,
    tx.netProfit.float32,
    tx.soldAt.toTime.toUnix.float32
  ]

proc depositTransactionToVector*(tx: DepositTransaction): seq[float32] =
  ## 入金トランザクションをベクトルに変換
  ## 次元: [amount, timestamp, reconciled]
  result = @[
    tx.amount.float32,
    tx.depositDate.toTime.toUnix.float32,
    (if tx.reconciled: 1.0'f32 else: 0.0'f32)
  ]

proc productMasterToVector*(product: ProductMaster): seq[float32] =
  ## 商品マスタをベクトルに変換
  ## 次元: [price, totalSalesCount, totalRevenue, lastSoldTimestamp]
  result = @[
    product.price.float32,
    product.totalSalesCount.float32,
    product.totalRevenue.float32,
    product.lastSoldDate.toTime.toUnix.float32
  ]

proc salesTransactionToMetadata*(tx: SalesTransaction): Table[string, JsonNode] =
  ## 売上トランザクションのメタデータ生成
  result = {
    "transactionId": %tx.transactionId,
    "orderNumber": %tx.orderNumber,
    "settlementId": %tx.settlementId,
    "sku": %tx.sku,
    "productName": %tx.productName,
    "soldAt": %tx.soldAt.format("yyyy-MM-dd HH:mm:ss"),
    "quantity": %tx.quantity,
    "unitPrice": %tx.unitPrice,
    "grossSales": %tx.grossSales,
    "commission": %tx.commission,
    "fbaFee": %tx.fbaFee,
    "otherFees": %tx.otherFees,
    "netProfit": %tx.netProfit,
    "shippingPrefecture": %tx.shippingPrefecture,
    "marketplace": %tx.marketplace,
    "createdAt": %tx.createdAt.format("yyyy-MM-dd HH:mm:ss")
  }.toTable

proc depositTransactionToMetadata*(tx: DepositTransaction): Table[string, JsonNode] =
  ## 入金トランザクションのメタデータ生成
  result = {
    "depositId": %tx.depositId,
    "depositDate": %tx.depositDate.format("yyyy-MM-dd"),
    "amount": %tx.amount,
    "source": %tx.source,
    "bankName": %tx.bankName,
    "branch": %tx.branch,
    "accountNumber": %tx.accountNumber,
    "reconciled": %tx.reconciled,
    "reconciledSalesIds": %tx.reconciledSalesIds,
    "createdAt": %tx.createdAt.format("yyyy-MM-dd HH:mm:ss")
  }.toTable

proc productMasterToMetadata*(product: ProductMaster): Table[string, JsonNode] =
  ## 商品マスタのメタデータ生成
  result = {
    "sku": %product.sku,
    "asin": %product.asin,
    "productName": %product.productName,
    "category": %product.category,
    "price": %product.price,
    "lastSoldDate": %product.lastSoldDate.format("yyyy-MM-dd"),
    "totalSalesCount": %product.totalSalesCount,
    "totalRevenue": %product.totalRevenue,
    "createdAt": %product.createdAt.format("yyyy-MM-dd HH:mm:ss"),
    "updatedAt": %product.updatedAt.format("yyyy-MM-dd HH:mm:ss")
  }.toTable

# ===== 神代DBMSストレージ初期化 =====

proc initKamishiroStorage*(dataPath: string): KamishiroStorage =
  ## 神代DBMSストレージの初期化
  echo "\n========================================="
  echo "Kamishiro Storage Initialization"
  echo "========================================="
  echo "Data path: ", dataPath

  # 神代DBMS設定
  let config = Config(
    dataPath: dataPath,
    maxMemory: 2 * 1024 * 1024 * 1024,  # 2GB
    compressionLevel: 5,
    numWorkers: 4,

    # Streaming & CDC有効化
    enableStreaming: true,
    streamingBatchSize: 1000,
    streamingBatchTimeoutMs: 100,
    streamingBackpressureThreshold: 0.85,
    streamingWindowSizeMs: 60000,  # 1分ウィンドウ
    streamingCheckpointIntervalMs: 30000,  # 30秒チェックポイント

    # egison-patterns最適化有効
    egisonOptimizations: true,
    egisonCacheSize: 10000,
    egisonParallelWorkers: 4,
    egisonUseAsync: true,
    egisonAsyncBackend: abActorModel,
    egisonBatchSize: 100,
    egisonAsyncThreshold: 50,

    # 分散アクター有効化
    enableDistributedActors: true,
    actorPlacementOptimization: true,
    wasmIsolation: false,  # 開発環境ではOFF

    # カーネル最適化
    enableKernelOptimizations: true,
    domainSpecificMemory: true,
    realtimeGuarantees: false  # ビジネスデータではリアルタイム保証不要
  )

  # 神代DBMS初期化
  echo "\n[1/3] Initializing Kamishiro DBMS..."
  let db = initKamishiroDBMS(config)

  # コレクション名
  let salesCollection = "sales_transactions"
  let depositCollection = "deposit_transactions"
  let productCollection = "product_masters"
  let aggregateCollection = "sales_aggregates"

  # コレクション作成
  echo "\n[2/3] Creating collections..."

  # 売上トランザクション用コレクション (8次元ベクトル)
  discard db.createCollection(
    salesCollection,
    vectorDims = 8,  # [unitPrice, quantity, grossSales, commission, fbaFee, otherFees, netProfit, timestamp]
    graphSchema = @[],
    metadata = {
      "description": %"Amazon sales transactions",
      "source": %"amazon-monthly-report",
      "domain": %"ecommerce"
    }.toTable
  )
  echo "  ✓ ", salesCollection, " (8D vector)"

  # 入金トランザクション用コレクション (3次元ベクトル)
  discard db.createCollection(
    depositCollection,
    vectorDims = 3,  # [amount, timestamp, reconciled]
    graphSchema = @[],
    metadata = {
      "description": %"Bank deposit transactions",
      "source": %"bank-statement",
      "domain": %"financial"
    }.toTable
  )
  echo "  ✓ ", depositCollection, " (3D vector)"

  # 商品マスタ用コレクション (4次元ベクトル)
  discard db.createCollection(
    productCollection,
    vectorDims = 4,  # [price, totalSalesCount, totalRevenue, lastSoldTimestamp]
    graphSchema = @[],
    metadata = {
      "description": %"Product master data",
      "source": %"etl-generated",
      "domain": %"retail"
    }.toTable
  )
  echo "  ✓ ", productCollection, " (4D vector)"

  # 売上集計用コレクション (6次元ベクトル)
  discard db.createCollection(
    aggregateCollection,
    vectorDims = 6,  # [salesCount, totalRevenue, totalCost, netProfit, avgUnitPrice, salesRank]
    graphSchema = @[],
    metadata = {
      "description": %"Product sales aggregates",
      "source": %"etl-generated",
      "domain": %"analytics"
    }.toTable
  )
  echo "  ✓ ", aggregateCollection, " (6D vector)"

  echo "\n[3/3] Kamishiro Storage initialization complete"
  echo "========================================="

  result = KamishiroStorage(
    db: db,
    dataPath: dataPath,
    isInitialized: true,
    salesCollection: salesCollection,
    depositCollection: depositCollection,
    productCollection: productCollection,
    aggregateCollection: aggregateCollection
  )

# ===== データ保存操作 =====

proc saveSalesTransaction*(storage: KamishiroStorage, tx: SalesTransaction): string =
  ## 売上トランザクションを保存
  let vector = tx.salesTransactionToVector()
  let metadata = tx.salesTransactionToMetadata()

  result = storage.db.insertVector(storage.salesCollection, vector, metadata)

proc saveSalesTransactionBatch*(storage: KamishiroStorage,
                               transactions: seq[SalesTransaction]): seq[string] =
  ## 売上トランザクションをバッチ保存
  var vectors: seq[seq[float32]] = @[]
  var metadataList: seq[Table[string, JsonNode]] = @[]

  for tx in transactions:
    vectors.add(tx.salesTransactionToVector())
    metadataList.add(tx.salesTransactionToMetadata())

  result = storage.db.insertBatch(storage.salesCollection, vectors, metadataList)

proc saveDepositTransaction*(storage: KamishiroStorage, tx: DepositTransaction): string =
  ## 入金トランザクションを保存
  let vector = tx.depositTransactionToVector()
  let metadata = tx.depositTransactionToMetadata()

  result = storage.db.insertVector(storage.depositCollection, vector, metadata)

proc saveDepositTransactionBatch*(storage: KamishiroStorage,
                                 transactions: seq[DepositTransaction]): seq[string] =
  ## 入金トランザクションをバッチ保存
  var vectors: seq[seq[float32]] = @[]
  var metadataList: seq[Table[string, JsonNode]] = @[]

  for tx in transactions:
    vectors.add(tx.depositTransactionToVector())
    metadataList.add(tx.depositTransactionToMetadata())

  result = storage.db.insertBatch(storage.depositCollection, vectors, metadataList)

proc saveProductMaster*(storage: KamishiroStorage, product: ProductMaster): string =
  ## 商品マスタを保存
  let vector = product.productMasterToVector()
  let metadata = product.productMasterToMetadata()

  result = storage.db.insertVector(storage.productCollection, vector, metadata)

proc saveProductMasterBatch*(storage: KamishiroStorage,
                            products: seq[ProductMaster]): seq[string] =
  ## 商品マスタをバッチ保存
  var vectors: seq[seq[float32]] = @[]
  var metadataList: seq[Table[string, JsonNode]] = @[]

  for product in products:
    vectors.add(product.productMasterToVector())
    metadataList.add(product.productMasterToMetadata())

  result = storage.db.insertBatch(storage.productCollection, vectors, metadataList)

# ===== 統計情報取得 =====

proc getStats*(storage: KamishiroStorage): JsonNode =
  ## ストレージ統計情報を取得
  result = storage.db.getStats()

  # コレクション別統計を追加
  result["collections"] = %*{
    "sales": storage.salesCollection,
    "deposits": storage.depositCollection,
    "products": storage.productCollection,
    "aggregates": storage.aggregateCollection
  }

proc getCollectionStats*(storage: KamishiroStorage): JsonNode =
  ## 全コレクションの統計
  let collections = storage.db.listCollections()

  result = %*{
    "total_collections": collections.len,
    "collections": collections.mapIt(%*{
      "name": it.name,
      "dimensions": it.dimensions,
      "vector_count": it.vectorCount,
      "index_type": $it.indexType
    })
  }

# ===== クリーンアップ =====

proc close*(storage: KamishiroStorage) =
  ## ストレージをクローズ
  if storage.isInitialized:
    echo "\nClosing Kamishiro Storage..."
    storage.db.close()
    echo "✓ Kamishiro Storage closed"
